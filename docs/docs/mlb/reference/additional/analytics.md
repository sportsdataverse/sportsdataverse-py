---
title: "MLB — additional Python functions — Analytics: add_sequence–mlb_player"
sidebar_label: "Analytics: add_sequence–mlb_player"
sidebar_position: 12
description: "MLB — additional Python functions — Analytics: add_sequence–mlb_player — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Analytics: add_sequence–mlb_player

### add_sequence_features {#add_sequence_features}

`add_sequence_features(feats: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Add within-game sequence, times-through-order, and workload features.

Consumes the output of `pitch_features`. Within each plate
appearance (`game_pk`, `pitcher`, `at_bat_number`, sorted by
`pitch_number`), adds `prev_pitch_type`/`prev_release_pos_x`/
`prev_release_pos_z`/`prev_plate_x`/`prev_plate_z` via
`shift(1)`. Within each game (`game_pk`, `pitcher`, sorted by
`at_bat_number` then `pitch_number`), adds `cum_pitches_game`
(running pitch count), `batter_faced_index` (distinct-`at_bat_number`
rank), and `times_through_order` (`min(3, (batter_faced_index-1)//9+1)`).
Every lag/rank is `.over(...)` scoped to avoid cross-game leakage.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `feats` | `DataFrame` |  | Output of `pitch_features`. |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`feats` plus the sequence/TTO/workload columns described above. Empty input returns a zero-row frame carrying the full schema.

| col_name | type | description |
|---|---|---|
| `prev_pitch_type` | String | Pitch type of the previous pitch in the same plate appearance (null on the first pitch). |
| `prev_release_pos_x` | Float64 | Horizontal release position of the previous pitch in the same plate appearance. |
| `prev_release_pos_z` | Float64 | Vertical release position of the previous pitch in the same plate appearance. |
| `prev_plate_x` | Float64 | Horizontal plate location of the previous pitch in the same plate appearance. |
| `prev_plate_z` | Float64 | Vertical plate location of the previous pitch in the same plate appearance. |
| `cum_pitches_game` | Int64 | Running count of pitches thrown by this pitcher so far in this game (inclusive of the current pitch). |
| `batter_faced_index` | Int64 | Dense rank of this plate appearance's at_bat_number within the game (1 = first batter faced). |
| `times_through_order` | Int64 | Times through the batting order, min(3, (batter_faced_index-1)//9 + 1). |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_features import pitch_features, add_sequence_features
feats = add_sequence_features(pitch_features(raw))
print(feats.select("times_through_order", "cum_pitches_game").tail())
```

### advancement_opportunities {#advancement_opportunities}

`advancement_opportunities(events: 'pl.DataFrame') -> 'pl.DataFrame'`

Extract each runner's chance to take an extra base, and what came of it.

One row per runner per play on which an extra base was there to take: a single with
a runner on first or second, a double with a runner on first, or a ball caught by an
outfielder in the air with fewer than two outs. See the module docstring for how the
outcome is read. A play whose outcome the pitches cannot tell is left out: a pinch
runner came in after it, or a walk-off hit ended the game first. That is about 1 play in 200.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `events` | `DataFrame` |  | Pitch-level frame, a `sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search` output. Filter it to the game types wanted. |

**Returns**

one row per opportunity. | Column | Type | Description | |---|---|---| | game_pk | Int64 | MLB game id | | at_bat_number | Int64 | Plate appearance number in the game, from 1 | | runner_id | Utf8 | MLBAM id of the runner facing the advancement decision | | opp_type | Utf8 | `first_to_third` or `second_to_home` (single), `first_to_home` (double), `tag_up` (third to home), `tag_up_second` (second to third) or `tag_up_first` (first to second) | | outcome | Utf8 | `advanced`, `held` or `out` | | took_extra | Int8 | 1 if the runner advanced the extra base, else 0 | | outs | Int64 | Outs before the play | | hit_location | Int64 | Position number of the first fielder to the ball | | hit_distance_sc | Float64 | Projected hit distance in feet |

| col_name | type | description |
|---|---|---|
| `game_pk` | Int64 | MLB game id (gamePk) of the play. |
| `at_bat_number` | Int64 | Number of the plate appearance in its game, counted from 1. |
| `runner_id` | String | MLBAM player id of the runner facing the advancement decision, stored as a string (taken from the on_1b, on_2b or on_3b occupant before the play). |
| `opp_type` | String | Kind of advancement opportunity: "first_to_third" or "second_to_home" (the batter singles), "first_to_home" (the batter doubles), or, on a ball an outfielder catches in the air with fewer than two outs, "tag_up" (third to home), "tag_up_second" (second to third) or "tag_up_first" (first to second). |
| `outcome` | String | "advanced" (the runner took the extra base), "held" (he stopped short of it) or "out" (he was put out on the bases). |
| `took_extra` | Int64 | 1 if the runner advanced the extra base, else 0, whether he held or was put out. |
| `outs` | Int64 | Outs in the half inning before the play (0, 1 or 2). |
| `hit_location` | Int64 | Position number (1 pitcher to 9 right fielder) of the first fielder to the ball; null when the feed gives none. |
| `hit_distance_sc` | Float64 | Projected distance of the batted ball, in feet; null when Statcast did not track it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a non-empty `events` lacks a column the extraction needs. |

**Example**

```python
from sportsdataverse.mlb.mlb_baserunning import advancement_opportunities
opps = advancement_opportunities(pitches)
```

### bip_trajectory_features {#bip_trajectory_features}

`bip_trajectory_features(bip: 'pl.DataFrame') -> 'pl.DataFrame'`

Add spray angle / hit distance / launch-angle bin / out label / position.

`spray_angle = atan2(hc_x - 125.42, 198.27 - hc_y)` (Savant's standard
`hc_x`/`hc_y` transform, home plate at the origin, positive = toward
first base).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `bip` | `DataFrame` |  | Balls-in-play frame (`hc_x`, `hc_y`, `hit_distance_sc`, `launch_angle`, `events`, `hit_location`). |

**Returns**

`bip` with added `spray_angle` (Float64), `hit_dist` (Float64), `la_bin` (Int64), `is_out` (Int8), `position` (Int64).

| col_name | type | description |
|---|---|---|
| `pitch_type` | String | Abbreviation of the pitch type thrown (e.g. FF, SL, CH). |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `release_speed` | Float64 | Pitch velocity out of the hand (mph). |
| `release_pos_x` | Float64 | Horizontal release position of the ball, catcher's perspective (feet). |
| `release_pos_z` | Float64 | Vertical release position of the ball, catcher's perspective (feet). |
| `player_name` | String | Player name carried through from the input Statcast frame, `Last, First` -- the batter for a default mlb_statcast_search pull, the pitcher for a `player_type="pitcher"` search. |
| `batter` | Int64 | MLBAM player id of the batter. |
| `pitcher` | Int64 | MLBAM player id of the pitcher. |
| `events` | String | Nested list of non-game events. |
| `description` | String | Long-form description text. |
| `spin_dir` | Float64 | Deprecated spin direction field, no longer populated. |
| `spin_rate_deprecated` | Float64 | Deprecated legacy spin-rate field, no longer populated. |
| `break_angle_deprecated` | Float64 | Deprecated legacy break-angle field, no longer populated. |
| `break_length_deprecated` | Float64 | Deprecated legacy break-length field, no longer populated. |
| `zone` | Float64 | Strike-zone region the pitch crossed (1-14 Gameday zone). |
| `des` | String | Full text description of the play. |
| `game_type` | String | Game type code (R, P, etc.). |
| `stand` | String | Side of the plate the batter is standing (L or R). |
| `p_throws` | String | Hand the pitcher throws with (L or R). |
| `home_team` | String | Home team name. |
| `away_team` | String | Away team name. |
| `type` | String | Record type / category. |
| `hit_location` | Float64 | Fielder position number that fielded the ball. |
| `bb_type` | String | Batted-ball type (ground_ball, line_drive, fly_ball, popup). |
| `balls` | Int64 | Ball count before the pitch. |
| `strikes` | Int64 | Strike count before the pitch. |
| `game_year` | Int64 | Season year of the game. |
| `pfx_x` | Float64 | Horizontal pitch movement from the catcher's perspective (feet). |
| `pfx_z` | Float64 | Vertical pitch movement from the catcher's perspective (feet). |
| `plate_x` | Float64 | Horizontal position of the pitch crossing the plate (feet from center). |
| `plate_z` | Float64 | Vertical position of the pitch crossing the plate (feet above ground). |
| `on_3b` | Int64 | MLBAM ID of the runner on third base, if any. |
| `on_2b` | Int64 | MLBAM ID of the runner on second base, if any. |
| `on_1b` | Int64 | MLBAM ID of the runner on first base, if any. |
| `outs_when_up` | Int64 | Number of outs when the batter came to the plate. |
| `inning` | Int64 | Inning number. |
| `inning_topbot` | String | Half of the inning (Top or Bot). |
| `hc_x` | Float64 | Hit coordinate X on the field diagram. |
| `hc_y` | Float64 | Hit coordinate Y on the field diagram. |
| `tfs_deprecated` | Float64 | Deprecated time-from-start field, no longer populated. |
| `tfs_zulu_deprecated` | Float64 | Deprecated Zulu time-from-start field, no longer populated. |
| `umpire` | Float64 | Deprecated umpire field, no longer populated. |
| `sv_id` | Float64 | Deprecated Sportvision/Statcast pitch identifier, no longer populated. |
| `vx0` | Float64 | Velocity of the pitch in the x-direction at y=50 ft (ft/s). |
| `vy0` | Float64 | Velocity of the pitch in the y-direction at y=50 ft (ft/s). |
| `vz0` | Float64 | Velocity of the pitch in the z-direction at y=50 ft (ft/s). |
| `ax` | Float64 | Acceleration of the pitch in the x-direction at y=50 ft (ft/s^2). |
| `ay` | Float64 | Acceleration of the pitch in the y-direction at y=50 ft (ft/s^2). |
| `az` | Float64 | Acceleration of the pitch in the z-direction at y=50 ft (ft/s^2). |
| `sz_top` | Float64 | Top of the batter's strike zone for the pitch (feet). |
| `sz_bot` | Float64 | Bottom of the batter's strike zone for the pitch (feet). |
| `hit_distance_sc` | Float64 | Statcast-measured projected distance of the batted ball (feet). |
| `launch_speed` | Float64 | Exit velocity of the batted ball (mph). |
| `launch_angle` | Float64 | Vertical launch angle of the batted ball (degrees). |
| `effective_speed` | Float64 | Perceived velocity adjusted for release extension (mph). |
| `release_spin_rate` | Float64 | Spin rate of the pitch at release (rpm). |
| `release_extension` | Float64 | Distance toward the plate at release (feet). |
| `game_pk` | Int64 | Unique game identifier. |
| `fielder_2` | Int64 | MLBAM ID of the catcher. |
| `fielder_3` | Int64 | MLBAM ID of the first baseman. |
| `fielder_4` | Int64 | MLBAM ID of the second baseman. |
| `fielder_5` | Int64 | MLBAM ID of the third baseman. |
| `fielder_6` | Int64 | MLBAM ID of the shortstop. |
| `fielder_7` | Int64 | MLBAM ID of the left fielder. |
| `fielder_8` | Int64 | MLBAM ID of the center fielder. |
| `fielder_9` | Int64 | MLBAM ID of the right fielder. |
| `release_pos_y` | Float64 | Release position of the ball toward the plate (feet). |
| `estimated_ba_using_speedangle` | Float64 | Expected batting average based on exit velocity and launch angle. |
| `estimated_woba_using_speedangle` | Float64 | Expected wOBA based on exit velocity and launch angle. |
| `woba_value` | Float64 | wOBA value assigned to the event. |
| `woba_denom` | Float64 | wOBA denominator (plate-appearance weight) for the event. |
| `babip_value` | Float64 | BABIP value assigned to the event (0 or 1). |
| `iso_value` | Float64 | Isolated power value assigned to the event. |
| `launch_speed_angle` | Float64 | Batted-ball classification code (1-6) from exit velocity and angle. |
| `at_bat_number` | Int64 | Sequential plate-appearance number within the game. |
| `pitch_number` | Int64 | Pitch number within the plate appearance. |
| `pitch_name` | String | Full name of the pitch type (e.g. 4-Seam Fastball, Slider). |
| `home_score` | Int64 | Home team score before the pitch (see post_home_score). |
| `away_score` | Int64 | Away team score before the pitch (see post_away_score). |
| `bat_score` | Int64 | Batting team score before the pitch. |
| `fld_score` | Int64 | Fielding team score before the pitch. |
| `post_away_score` | Int64 | Away team score after the pitch. |
| `post_home_score` | Int64 | Home team score after the pitch. |
| `post_bat_score` | Int64 | Batting team score after the pitch. |
| `post_fld_score` | Int64 | Fielding team score after the pitch. |
| `if_fielding_alignment` | String | Infield defensive alignment (Standard, Strategic, Infield shift). |
| `of_fielding_alignment` | String | Outfield defensive alignment (Standard, Strategic, 4th outfielder). |
| `spin_axis` | Float64 | Spin axis of the pitch as a clock-face angle (degrees). |
| `delta_home_win_exp` | Float64 | Change in home team win expectancy on the play. |
| `delta_run_exp` | Float64 | Change in run expectancy on the play. |
| `bat_speed` | Float64 | Bat speed at the point of contact (mph). |
| `swing_length` | Float64 | Length of the swing path to contact (feet). |
| `miss_distance` | Float64 |  |
| `estimated_slg_using_speedangle` | Float64 | Expected slugging based on exit velocity and launch angle. |
| `delta_pitcher_run_exp` | Float64 | Change in run expectancy credited to the pitcher. |
| `hyper_speed` | Float64 | Adjusted (90th-percentile) exit velocity (mph). |
| `home_score_diff` | Int64 | Home team score minus away team score before the pitch. |
| `bat_score_diff` | Int64 | Batting team score minus fielding team score before the pitch. |
| `home_win_exp` | Float64 | Home team win expectancy before the play. |
| `bat_win_exp` | Float64 | Batting team win expectancy before the play. |
| `age_pit_legacy` | Int64 | Pitcher age using the legacy calculation. |
| `age_bat_legacy` | Int64 | Batter age using the legacy calculation. |
| `age_pit` | Int64 | Pitcher age for the season. |
| `age_bat` | Int64 | Batter age for the season. |
| `n_thruorder_pitcher` | Int64 | Times through the order the pitcher is facing the lineup. |
| `n_priorpa_thisgame_player_at_bat` | Int64 | Number of prior plate appearances by the batter in the game. |
| `pitcher_days_since_prev_game` | Float64 | Days since the pitcher's previous game appearance. |
| `batter_days_since_prev_game` | Int64 | Days since the batter's previous game appearance. |
| `pitcher_days_until_next_game` | Float64 | Days until the pitcher's next game appearance. |
| `batter_days_until_next_game` | Float64 | Days until the batter's next game appearance. |
| `api_break_z_with_gravity` | Float64 | Vertical pitch break including gravity (inches). |
| `api_break_x_arm` | Float64 | Horizontal pitch break to the pitcher's arm side (inches). |
| `api_break_x_batter_in` | Float64 | Horizontal pitch break toward/away from the batter (inches). |
| `arm_angle` | Float64 | Pitcher's arm angle at release (degrees). |
| `attack_angle` | Float64 | Angle of the bat's path at contact (degrees). |
| `attack_direction` | Float64 | Horizontal direction of the swing at contact (degrees). |
| `swing_path_tilt` | Float64 | Vertical tilt of the swing path (degrees). |
| `intercept_ball_minus_batter_pos_x_inches` | Float64 | Horizontal offset of ball-bat intercept from batter position (inches). |
| `intercept_ball_minus_batter_pos_y_inches` | Float64 | Depth offset of ball-bat intercept from batter position (inches). |
| `spray_angle` | Float64 | Horizontal spray angle of the batted ball in radians, computed as atan2(hc_x - 125.42, 198.27 - hc_y) with home plate at the origin. Zero is straight up the middle and positive values point toward first base. |
| `hit_dist` | Float64 | Statcast projected hit distance (hit_distance_sc) cast to a float. |
| `la_bin` | Int64 | Launch-angle bin index, computed as floor(launch_angle / 5), so each bin spans 5 degrees (e.g., 2 covers 10 to just under 15 degrees). |
| `is_out` | Int64 | Out label for the ball in play: 1 if the play's event is one of the module's recognized out events, otherwise 0. A missing event counts as 0. |
| `position` | Int64 | Listed roster position (G, F, C, etc.). |

**Example**

```python
from sportsdataverse.mlb.mlb_fielding_oaa import bip_trajectory_features
feats = bip_trajectory_features(bip)
```

### called_strike_prob_grid {#called_strike_prob_grid}

`called_strike_prob_grid(pitches: 'pl.DataFrame', *, x_bin: 'float' = 0.1, z_bin: 'float' = 0.1, alpha: 'float' = 1.0) -> 'pl.DataFrame'`

Empirical called-strike-probability grid over `(stand, plate_x, pz_norm)`.

Pitch height is normalized within the batter's strike zone
(`pz_norm = (plate_z - sz_bot) / (sz_top - sz_bot)`) so the grid is
zone-relative and comparable across batters; `plate_x` is kept raw
(feet from the plate's center). Rate per bin is Laplace-smoothed:
`(strikes + alpha) / (n + 2 * alpha)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Pitch-level takes frame (`plate_x`, `plate_z`, `sz_top`, `sz_bot`, `stand`, `description`). |
| `x_bin` | `float` | `0.1` | Bin width for `plate_x`, in feet. Defaults to `0.1`. |
| `z_bin` | `float` | `0.1` | Bin width for zone-normalized height. Defaults to `0.1`. |
| `alpha` | `float` | `1.0` | Laplace smoothing strength. Defaults to `1.0`. |

**Returns**

one row per observed `(stand, px_bin, pz_bin)`. | Column | Type | Description | |---|---|---| | stand | Utf8 | Batter handedness (`L`/`R`) | | px_bin | Int64 | Horizontal plate-location bin index | | pz_bin | Int64 | Zone-normalized vertical bin index | | p_strike | Float64 | Laplace-smoothed empirical called-strike probability | | n | Int64 | Takes observed in this bin |

| col_name | type | description |
|---|---|---|
| `stand` | String | Side of the plate the batter is standing (L or R). |
| `px_bin` | Int64 | Horizontal plate-location bin index, computed as floor(plate_x / x_bin), where plate_x is the pitch's horizontal location in feet relative to the center of the plate and x_bin defaults to 0.1 ft. |
| `pz_bin` | Int64 | Vertical bin index on zone-normalized height, computed as floor(pz_norm / z_bin), where pz_norm = (plate_z - sz_bot) / (sz_top - sz_bot) and z_bin defaults to 0.1. Values 0–9 fall within the batter's strike zone at the default width. |
| `p_strike` | Float64 | Laplace-smoothed empirical called-strike probability for the bin, computed as (called strikes + alpha) / (n + 2 * alpha) with alpha defaulting to 1.0. |
| `n` | Int64 | Number of taken pitches observed in the `stand`, `px_bin` and `pz_bin` bin, used as the unsmoothed sample size behind `p_strike`. |

**Example**

```python
from sportsdataverse.mlb.mlb_catcher_framing import called_strike_prob_grid
grid = called_strike_prob_grid(pitches, alpha=1.0)
```

### catch_prob_surface {#catch_prob_surface}

`catch_prob_surface(bip: 'pl.DataFrame', *, dist_bin: 'float' = 10.0, spray_bin: 'float' = 0.1, alpha: 'float' = 2.0) -> 'pl.DataFrame'`

Empirical catch-probability surface over `(position, distance, spray, launch angle)`.

Rate per bin is Laplace-smoothed: `(outs + alpha) / (n + 2 * alpha)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `bip` | `DataFrame` |  | Balls-in-play frame (see `bip_trajectory_features`). |
| `dist_bin` | `float` | `10.0` | Bin width for hit distance, in feet. Defaults to `10.0`. |
| `spray_bin` | `float` | `0.1` | Bin width for spray angle, in radians. Defaults to `0.1`. |
| `alpha` | `float` | `2.0` | Laplace smoothing strength. Defaults to `2.0`. |

**Returns**

one row per observed `(position, dist_b, spray_b, la_bin)`. | Column | Type | Description | |---|---|---| | position | Int64 | Responsible fielder position (Savant `hit_location`, 1-9) | | dist_b | Int64 | Hit-distance bin index | | spray_b | Int64 | Spray-angle bin index | | la_bin | Int64 | Launch-angle bin index (hang-time proxy) | | p_catch | Float64 | Laplace-smoothed empirical out (catch) probability | | n | Int64 | Balls in play observed in this bin |

| col_name | type | description |
|---|---|---|
| `position` | Int64 | Listed roster position (G, F, C, etc.). |
| `dist_b` | Int64 | Hit-distance bin index: the floor of the Statcast hit distance in feet divided by the bin width (10 feet by default), so 25 covers roughly 250–259 ft at the default width. |
| `spray_b` | Int64 | Spray-angle bin index: the floor of the spray angle in radians divided by the bin width (0.1 rad by default). The spray angle has home plate at the origin, and positive values point toward first base. |
| `la_bin` | Int64 | Launch-angle bin index, used as a hang-time proxy: the floor of the launch angle in degrees divided by 5, so each bin spans 5 degrees. |
| `p_catch` | Float64 | Laplace-smoothed empirical probability that a ball in play in this bin was converted into an out, computed as (outs + alpha) / (n + 2·alpha) with alpha defaulting to 2. |
| `n` | Int64 | Number of balls in play observed in this position, distance, spray and launch-angle bin. |

**Example**

```python
from sportsdataverse.mlb.mlb_fielding_oaa import catch_prob_surface
surface = catch_prob_surface(bip, alpha=2.0)
```

### fit_zone_model {#fit_zone_model}

`fit_zone_model(pitches: 'pl.DataFrame') -> 'Dict[str, Any]'`

Fit a logistic P(called strike | zone coordinates) on called pitches.

Compute-on-demand -- **no artifact is bundled or cached to disk.**
L2-regularized (`1e-4`) mean log-loss, minimized via
`scipy.optimize.minimize(method="L-BFGS-B")`. When the frame spans 2026
(`game_year` / `game_date`), the 2026+ pitches are excluded with a
`UserWarning`: their locations are middle-of-plate against the ABS zone,
not the frame the rest of the corpus is in
(`rules/mlb.yaml#mlb-2026-savant-plate-location-middle-of-plate`). A frame
entirely from 2026 on is fit on its own pitches.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Frame of pitches with `description` (filtered to `{"called_strike", "ball"}`), `plate_x`, `plate_z`, `sz_top`, `sz_bot`, and `game_year` or `game_date` when the frame spans the 2026 boundary. |

**Returns**

`{"coef": list[float] (7,), "intercept": float, "features": list[str]}`. All-zero `coef` and `intercept` 0.0 (P = 0.5 for every pitch), with a `UserWarning`, if fewer than 2 called pitches are available (degenerate fit).

**Example**

```python
from sportsdataverse.mlb.mlb_umpire_zone import fit_zone_model
model = fit_zone_model(pitches)
```

### mlb_baserunning_value {#mlb_baserunning_value}

`mlb_baserunning_value(events: 'Union[pl.DataFrame, pd.DataFrame]', sprint_speed: 'Optional[Union[pl.DataFrame, pd.DataFrame]]' = None, *, speed_bin: 'float' = 1.0, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Per-runner baserunning runs from extra bases taken above expected.

Each opportunity is worth `RUN_VALUES["extra_base"]` if the runner took the base,
`RUN_VALUES["cs"]` if he was put out and 0 if he held, less the average of the plays he
is compared with, fitted on the same `events` (each runner's own plays included).

Without `sprint_speed` those are plays like it by any runner, so a fast runner gets credit
for his speed. This is the value to set beside Savant: over the full 2024 season it correlates
0.76 with `runner_runs_xb` of the baserunning run-value leaderboard (180 runners).
With `sprint_speed` they are the plays of runners as fast as he is, so what is left is how
well he uses his speed; that version is not meant to match Savant (0.39 on the same runners).
Stolen bases are not included, and Savant's `runner_runs_tot` does include them.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `events` | `Union[DataFrame, DataFrame]` |  | Pitch-level frame passed to `advancement_opportunities`. MiLB feeds run through the same function; Savant has no MiLB sprint-speed board, so leave `sprint_speed` out. |
| `sprint_speed` | `Optional[Union[DataFrame, DataFrame]]` | `None` | Leave out to compare with an average runner. To compare with runners of the same speed, a `sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_sprint_speed` frame as returned, polars or pandas: its `player_id` (integer or text) is the runner's MLBAM id; a `runner_id` column, if present, is used instead. Either way the ids are normalized to their digits and checked (non-numeric, fractional or duplicate ids raise; rows with no id are dropped). Plus `sprint_speed` (ft/sec). A runner who is not on the board is scored against a flat 0.5; when that is every runner (an empty board, or one from the wrong season) the call warns. |
| `speed_bin` | `float` | `1.0` | Bin width (ft/sec) for the sprint-speed bucket. Defaults to `1.0`. Only used with `sprint_speed`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

one row per runner. | Column | Type | Description | |---|---|---| | runner_id | Utf8 | Runner MLBAM id | | opportunities | Int64 | Advancement opportunities faced | | outs_on_bases | Int64 | Opportunities on which the runner was put out | | extra_bases_above_expected | Float64 | Sum of (took_extra - expected rate) | | baserunning_runs | Float64 | Runs from bases taken and outs made, above expected |

| col_name | type | description |
|---|---|---|
| `runner_id` | String | MLBAM id of the runner, as text (e.g., "660271"), read from the pitches' on_1b, on_2b and on_3b columns. |
| `opportunities` | Int64 | Number of chances to take an extra base the runner had in the input pitches: the rows advancement_opportunities returns for them. |
| `outs_on_bases` | Int64 | Number of those chances on which the runner was put out trying to advance. |
| `extra_bases_above_expected` | Float64 | Sum over the runner's opportunities of took-the-extra-base (0 or 1) minus the expected rate, fitted on the same pitches. The rate is the average runner's on plays of the same type, two-out state, fielder and hit distance, or that of runners with the same sprint speed when a sprint-speed board is passed. |
| `baserunning_runs` | Float64 | Extra bases above expected times the run value of an extra base (RUN_VALUES["extra_base"], 0.22 runs), minus the cost of each out on the bases (RUN_VALUES["cs"], -0.467 runs), in runs; higher is better. Stolen bases are not in it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `events` lacks a column `advancement_opportunities` needs, or the ids of `sprint_speed` can't be matched to runners. |

**Example**

```python
from sportsdataverse.mlb.mlb_baserunning import mlb_baserunning_value
baserunning = mlb_baserunning_value(pitches)

# Against runners of the same speed

judgement = mlb_baserunning_value(pitches, sprint_speed)
```

### mlb_catcher_blocking {#mlb_catcher_blocking}

`mlb_catcher_blocking(pitches: "'pl.DataFrame'", *, dirt_bin_width: 'float' = 0.2, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-catcher blocking runs from a dirt-pitch block-probability model.

A block opportunity is a pitch below the strike zone (`pz_norm < 0`)
with a runner on base, or a pitch whose `des` narrates a wild
pitch/passed ball (see module docstring for why `des`, not
`events`). Expected block probability is the empirical block rate
within the pitch's dirt-depth bin; `blocking_runs =
blocks_above_expected * RUN_VALUES["wp_pb"]` (the documented fallback
constant -- the narrating row's `delta_run_exp` bundles the primary
batter outcome with the WP/PB and cannot isolate the latter's value).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Pitch-level frame with `plate_z`/`sz_top`/`sz_bot`, `fielder_2`, `des` (or `events` as a fallback), and (if present) `on_1b`/`on_2b`/`on_3b`. MiLB feeds (e.g. `sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search_minors`) run through the same function -- there is no Savant blocking leaderboard oracle for MiLB. |
| `dirt_bin_width` | `float` | `0.2` | Bin width for the below-zone depth bucket. Defaults to `0.2` (zone-normalized units). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

one row per catcher. | Column | Type | Description | |---|---|---| | catcher_id | Utf8 | Catcher MLBAM id (Savant `fielder_2`) | | block_opps | Int64 | Dirt-pitch block opportunities faced | | blocks_above_expected | Float64 | Sum of (blocked - expected block rate) | | blocking_runs | Float64 | blocks_above_expected x RUN_VALUES["wp_pb"] |

| col_name | type | description |
|---|---|---|
| `catcher_id` | String | MLBAM player id of the catcher, taken from the Statcast fielder_2 field and stored as a string. |
| `block_opps` | Int64 | Count of block opportunities the catcher faced. An opportunity is a pitch below the strike zone with a runner on base, or a pitch whose description narrates a wild pitch or passed ball. |
| `blocks_above_expected` | Float64 | Sum over the catcher's block opportunities of the blocked indicator (1 unless the pitch became a wild pitch or passed ball) minus the empirical block rate for that pitch's below-zone depth bin. |
| `blocking_runs` | Float64 | Run value of the catcher's blocking: blocks above expected multiplied by the package's fixed run value for a wild pitch or passed ball. Positive values mean runs saved. |

**Example**

```python
from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_blocking
blocking = mlb_catcher_blocking(pitches)

# Pipeline next step (one line)

blocking.filter(pl.col("block_opps") >= 50).sort("blocking_runs", descending=True)
```

### mlb_catcher_framing {#mlb_catcher_framing}

`mlb_catcher_framing(pitches: 'pl.DataFrame', *, shadow_lo: 'float' = 0.1, shadow_hi: 'float' = 0.9, season_type: 'str' = 'regular', return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Per-catcher framing runs from a smooth called-strike logistic (Savant method).

A logistic P(called strike | zone location) is fit on all takes (the T6.4
zone model, `sportsdataverse.mlb.mlb_umpire_zone.mlb_umpire_called_strike_prob`);
then, over **shadow-zone** takes only -- those with `shadow_lo <=
P_strike <= shadow_hi`, i.e. near the rulebook edge where receiving
actually moves the call -- `framing_run = (actual_strike - P_strike) *
strike_run_value(count)`. `strike_run_value` is the count's defensive
run value from
`sportsdataverse.mlb.mlb_run_values.count_strike_run_value`. Summed
per catcher (Savant's `fielder_2`, cast `Utf8` at the boundary). The
`takes` column counts *all* takes handled (workload), while the runs sum
only over the frameable shadow-zone subset.

Both sums are centered on the league: the regular season's mean per take is
subtracted once for every take the catcher received, so a regular season's
catchers add up to zero. The zone logistic calls near-edge pitches strikes
slightly too often (0.508 against 0.499 actual over 2024's shadow zone, and
more so with two strikes, where a strike is worth most), which charged
every catcher about 0.9 runs per 1,000 takes. On full seasons against
Savant's `rv_tot` (catchers with 500+ takes), centering moved the
correlation from 0.885 to 0.945 in 2024 (n=58) and from 0.898 to 0.945 in
2019 (n=64), and the mean gap from -5.2 to -0.2 and from -4.8 to 0.0 runs.

From 2026 every call is challengeable and Savant's location frame moves to
the middle of the plate (`rules/mlb.yaml#mlb-2026-abs-challenge-system`,
`#mlb-2026-savant-plate-location-middle-of-plate`): the location logistic
is fit on pre-2026 takes only (a `UserWarning` when 2026+ rows are
present) and a catcher's 2026+ takes are summed on their own row,
`abs_era = True`, so framing runs earned against challengeable calls are
never added to pre-2026 ones. Each era is centered on its own takes.

Season type: the frame is first cut to one season type by Savant's
`game_type` (`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`),
so spring training, exhibition and All-Star takes never count. The
called-strike logistic and the count run values are always FIT on the
frame's regular-season pitches. A `season_type="postseason"` table scores
postseason takes against that regular-season zone and those run values:
a postseason has only about 5,000 takes, the zone an umpire calls does not
change in October, and a postseason-only fit would let one series' umpires
define "expected". The league mean that centers the table is the regular
season's too, so a postseason table need not add up to zero. A frame with
no regular-season rows falls back to fitting on the postseason rows, with a
`UserWarning`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Pitch-level frame with the take columns (`plate_x`/`plate_z`/`sz_top`/`sz_bot`/`stand`/ `description`/`balls`/`strikes`/`delta_run_exp`/ `fielder_2`/`game_type`). MiLB feeds (e.g. `sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search_minors`) run through the same function -- there is simply no Savant leaderboard oracle to gate MiLB output against. |
| `shadow_lo` | `float` | `0.1` | Lower P(strike) bound of the frameable shadow zone. Defaults to `0.1`. |
| `shadow_hi` | `float` | `0.9` | Upper P(strike) bound of the frameable shadow zone. Defaults to `0.9`. |
| `season_type` | `str` | `'regular'` | `"regular"` (default, `game_type == "R"`) or `"postseason"` (`game_type` in `F`/`D`/`L`/`W`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

one row per catcher and era (one per catcher on a frame that does not span 2026), over the chosen season type's takes only. | Column | Type | Description | |---|---|---| | catcher_id | Utf8 | Catcher MLBAM id (Savant `fielder_2`) | | abs_era | Boolean | The takes are from 2026 on: challengeable calls, middle-of-plate frame | | takes | Int64 | Called-strike + ball takes caught (all, workload) | | framing_runs | Float64 | Sum over shadow-zone takes of (actual - P_strike) x count run-value, centered on the league | | strikes_gained | Float64 | Sum over shadow-zone takes of (actual - P_strike), centered on the league |

| col_name | type | description |
|---|---|---|
| `catcher_id` | String | MLBAM player id of the catcher, taken from Savant's fielder_2 and stored as a string. |
| `abs_era` | Boolean | The pitch is from 2026 on -- Savant location at the middle of the plate against the ABS zone, and the call was challengeable (rules/mlb.yaml#mlb-2026-abs-challenge-system); excluded from the fit, scored and reported on its own row. |
| `takes` | Int64 | Count of all called-strike and ball takes the catcher handled in that era for the chosen season type, including takes outside the shadow zone; a workload measure. |
| `framing_runs` | Float64 | Framing runs above expected, summed over shadow-zone takes only: for each take, (1 if called strike else 0, minus the modeled called-strike probability) times the count's strike run value. Centered: the regular season's league mean per take is subtracted, so a regular season adds up to zero. Positive means runs saved for the defense. |
| `strikes_gained` | Float64 | Extra called strikes above expected over shadow-zone takes, summed as (1 if called strike else 0, minus the modeled called-strike probability) without any run-value weighting, centered on the regular season's league mean per take. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season_type` is unknown, or `pitches` has rows but no `game_type` column. |

**Example**

```python
from sportsdataverse.mlb.mlb_catcher_framing import mlb_catcher_framing
framing = mlb_catcher_framing(pitches)

# Useful parameter combination

framing_pd = mlb_catcher_framing(pitches, shadow_lo=0.15, shadow_hi=0.85, return_as_pandas=True)

# Pipeline next step (one line)

framing.filter(pl.col("takes") >= 500).sort("framing_runs", descending=True)
```

### mlb_catcher_throwing {#mlb_catcher_throwing}

`mlb_catcher_throwing(sb_attempts: "'pl.DataFrame'", poptime: "'Optional[pl.DataFrame]'" = None, *, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-catcher caught-stealing (throwing) value = caught-stealing above average.

Mirrors Savant's `catcher_stealing_runs` leaderboard: `throwing_runs =
cs_above_expected * |RUN_VALUES["cs"] - RUN_VALUES["sb"]|` where
`cs_above_expected` sums `(caught - expected CS rate)` over the
catcher's attempts. **The expected CS rate is catcher-INDEPENDENT** -- the
empirical league CS rate for the attempt's *difficulty* stratum (the
attempted `base`, since a steal of 3rd is caught far more often than a
steal of 2nd), NOT a function of the catcher's own pop time. The catcher's
arm/pop time/exchange is the *skill* that produces caught-stealings above
that baseline; the **prior implementation conditioned the expectation on
the catcher's own binned pop time, which canceled exactly the signal
Savant measures** (it correlated ~0 / slightly negative with the
leaderboard -- the fixed model correlates positively).

Run value uses the documented `RUN_VALUES` fallback constants (see
`sportsdataverse.mlb.mlb_stolen_base` for why a real-capture
attempt's `delta_run_exp` cannot isolate the steal's own run value from
the bundled primary batter outcome it is narrated alongside).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sb_attempts` | `DataFrame` |  | One row per stolen-base attempt: for a season, the `catcher_throw` rows of `sportsdataverse.mlb.mlb_stolen_base.sb_attempts_from_statsapi` (`sportsdataverse.mlb.mlb_stolen_base.sb_attempts_from_pitches` sees only about 1 attempt in 10), with `catcher_id` (Utf8), `outcome` (`"success"` \\| `"caught"`) and (for the difficulty baseline) `base`. MiLB feeds run through the same function -- there is no Savant throwing leaderboard oracle for MiLB. |
| `poptime` | `Optional[DataFrame]` | `None` | Accepted for call-site compatibility and **not used** -- pop time is the catcher's own skill (the mechanism producing above-average CS), so it must never enter the *expected* CS model. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

one row per catcher. | Column | Type | Description | |---|---|---| | catcher_id | Utf8 | Catcher MLBAM id | | attempts | Int64 | Stolen-base attempts caught behind the plate | | cs_above_expected | Float64 | Sum of (caught - per-base league CS rate) | | throwing_runs | Float64 | cs_above_expected x \|RUN_VALUES["cs"] - RUN_VALUES["sb"]\| |

| col_name | type | description |
|---|---|---|
| `catcher_id` | String | MLBAM player id of the catcher behind the plate on the stolen-base attempts, stored as a string. |
| `attempts` | Int64 | Number of batted-ball events (attempts). |
| `cs_above_expected` | Float64 | Caught stealings above expected: the sum over the catcher's attempts of (1 if caught, else 0) minus the league caught-stealing rate for the attempted base. The baseline rate does not depend on the catcher. |
| `throwing_runs` | Float64 | Run value of the catcher's throwing: cs_above_expected multiplied by the absolute run-value gap between a caught stealing and a successful steal. Positive values mean runs saved, and rows are sorted by this column in descending order. |

**Example**

```python
from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_throwing
throwing = mlb_catcher_throwing(sb_attempts)
```

### mlb_event_run_values {#mlb_event_run_values}

`mlb_event_run_values(pbp: 'pl.DataFrame', runners: 'pl.DataFrame', schedule: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Average run value of each way a plate appearance can end, in one season's own play.

The value is the change in run expectancy plus the runs that scored. Plate appearances with a
steal, wild pitch or pickoff during them are left out, as is the bottom of the ninth on. Endings
seen fewer than 25 times share one value.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One season of `load_mlb_pbp`. |
| `runners` | `DataFrame` |  | The same season of `load_mlb_runners`. |
| `schedule` | `DataFrame` |  | The same season of `load_mlb_schedule`. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per season and ending. | Column | Type | Description | |---|---|---| | season | Int64 | Season | | event_type | Utf8 | How the plate appearance ended | | n | Int64 | Plate appearances that ended this way and count toward the average | | run_value | Float64 | Average runs added |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season. |
| `event_type` | String | How the plate appearance ended. |
| `n` | Int64 | Plate appearances that ended this way and count toward the average. Under 25, the value is shared with the other rare endings. |
| `run_value` | Float64 | Average runs added. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_pbp, load_mlb_runners, load_mlb_schedule, mlb_event_run_values
values = mlb_event_run_values(load_mlb_pbp([2024]), load_mlb_runners([2024]), load_mlb_schedule([2024]))
```

### mlb_fielding_oaa {#mlb_fielding_oaa}

`mlb_fielding_oaa(bip: 'pl.DataFrame', *, l2: 'float' = 0.0001, min_fit: 'int' = 50, by_direction: 'bool' = False, season_type: 'str' = 'regular', return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Per-fielder outs above average from a per-position catch-probability logistic.

`oaa = sum(is_out - p_catch)` per `(fielder_id, position)`, where
`p_catch` is a **smooth per-position logistic** P(out | landing
distance, launch angle, exit velocity, spray angle) (exit velocity x
launch angle proxy the hang time). A position with fewer than `min_fit`
balls in play falls back to its mean out rate. This replaced a coarse
empirical bin surface, roughly halving the gap to Savant's leaderboard
(full-season Pearson ~0.40 -> ~0.60). The fielder id is resolved
dynamically from the responsible position's `fielder_{position}` column
(cast `Utf8` at the boundary).

Season type: the frame is first cut to one season type by Savant's
`game_type` (`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`),
so spring training, exhibition and All-Star balls in play never count. The
per-position catch logistic is always FIT on the frame's regular-season
balls in play. A `season_type="postseason"` table scores postseason
balls in play against that regular-season fit, and splits directions
against the regular-season median landing spots: a postseason has about
2,000 balls in play over nine positions, so a per-position fit on it would
be noise, and a catch's difficulty does not change in October. A frame
with no regular-season rows falls back to fitting on the postseason rows,
with a `UserWarning`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `bip` | `DataFrame` |  | Balls-in-play frame with `hc_x`/`hc_y`, `hit_distance_sc`, `launch_angle`, `launch_speed`, `hit_location`, `events`, `game_type`, and the `fielder_1`..`fielder_9` responsible-player columns. MiLB input (e.g. `sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search_minors`) runs through the same function -- there is no Savant OAA leaderboard oracle for MiLB. |
| `l2` | `float` | `0.0001` | L2 penalty for the per-position logistic. Defaults to `1e-4`. |
| `min_fit` | `int` | `50` | Minimum balls in play for a position to fit its own logistic; below this the position's mean out rate is used. Defaults to `50`. |
| `by_direction` | `bool` | `False` | Split each fielder-position into `in` / `back` / `lateral` buckets, using the position's own median landing spot as a stand-in for the fielder start coordinates the public feed lacks (a documented approximation). The split re-groups the same scored balls in play, so the three rows sum exactly to the undirected `oaa`. Defaults to `False`. |
| `season_type` | `str` | `'regular'` | `"regular"` (default, `game_type == "R"`) or `"postseason"` (`game_type` in `F`/`D`/`L`/`W`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

one row per `(fielder_id, position)` -- or per `(fielder_id, position, direction)` when `by_direction=True` -- with `opportunities` and `oaa`, over the chosen season type's balls in play only. The rendered column table comes from the committed returns schema (`tools/codegen/schemas/autodoc/mlb/mlb_fielding_oaa.yaml`); a Markdown table written here would be collapsed onto one line by the docs renderer, which joins the lines of a `Returns:` block.

| col_name | type | description |
|---|---|---|
| `fielder_id` | String | Responsible fielder's MLBAM id (the fielder charged with the ball in play). |
| `position` | Int64 | Fielding position from Savant's `hit_location`, 1-9. |
| `direction` | String | Movement direction the catch required -- `in`, `back` or `lateral`. Present only when the call passes `by_direction=True`; the three rows re-group the same scored balls in play, so they sum exactly to the undirected `oaa`. |
| `opportunities` | Int64 | Balls in play charged to this fielder (the denominator of the OAA sum). |
| `oaa` | Float64 | Outs above average -- the sum of (out - expected catch probability) over this fielder's opportunities. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season_type` is unknown, or `bip` has rows but no `game_type` column. |

**Example**

```python
from sportsdataverse.mlb.mlb_fielding_oaa import mlb_fielding_oaa
oaa = mlb_fielding_oaa(bip)

# Per-direction splits (sum to the undirected OAA)

mlb_fielding_oaa(bip, by_direction=True)

# Pipeline next step (one line)

oaa.filter(pl.col("opportunities") >= 100).sort("oaa", descending=True)
```

### mlb_game_story {#mlb_game_story}

`mlb_game_story(pbp: 'pl.DataFrame', schedule: 'pl.DataFrame', wpa: 'pl.DataFrame', re24: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

How the winner won it, for one or many MLB games: edges in runs, the moment, innings, runs, performers.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_mlb_pbp` plate appearances, one or many games. |
| `schedule` | `DataFrame` |  | `load_mlb_schedule` rows (`game_pk`, `season`, the team ids and the final score). |
| `wpa` | `DataFrame` |  | `load_mlb_wpa` or `mlb_win_probability_added` rows for the same games. |
| `re24` | `DataFrame` |  | `load_mlb_re24_matrix` rows for the games' seasons. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars. |

**Returns**

`{"summary", "edges", "moment", "periods", "runs", "performers"}`, the frames of `~sportsdataverse._common.game_story.GAME_STORY_SCHEMAS`: the staffs' runs saved (`starting_pitching`, `bullpen`) and the `home_runs` / `risp_hits` splits, in runs and ranked; the largest-WPA plate appearance; innings (an extra inning keeps its number); each side's largest unanswered run; the top WPA player (`player_name` null: the releases carry ids only). Rows without a game key (`game_pk`, or `game_id` in `wpa`) are dropped with a `UserWarning`.

`summary`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's MLB game_pk. |
| `home_team_id` | Int64 | Home team's MLB team id. |
| `away_team_id` | Int64 | Away team's MLB team id. |
| `home_score` | Int64 | Home team's official final score. |
| `away_score` | Int64 | Away team's official final score. |
| `winner_team_id` | Int64 | Winning team's id; null on a tie. |
| `loser_team_id` | Int64 | Losing team's id; null on a tie. |
| `margin` | Int64 | Winner's final score less the loser's; 0 on a tie. |
| `decided` | Boolean | True when the game has a winner (false on a tie). |
| `periods_agree` | Boolean | True when the period sums (from the play-by-play's running score) equal the official final; false flags a source whose plays end on another score. |
| `n_periods` | Int64 | Periods played, overtimes included. |
| `overtime` | Boolean | True when the game went past regulation. |
| `pbp_partial` | Boolean | True when the game is told on plays that stop short of its final (college football given the schedule's finals), so the final is the schedule's and the other frames cover only the plays there are; false otherwise. |

`edges`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's MLB game_pk. |
| `winner_team_id` | Int64 | Winning team's id (null on a tie, where the edges read from the home side's view). |
| `loser_team_id` | Int64 | Losing team's id (null on a tie). |
| `edge` | String | Edge name. Accounting: starting_pitching, bullpen (RE24 each staff allowed, negated: runs saved against expectation; together close to the margin). Splits: home_runs (runs on home runs), risp_hits (hits with a runner on second or third, priced at the runs scored on them). |
| `kind` | String | accounting for edges that split the game between them (their points_worth add up to the margin, exactly or nearly; see the function's docstring), split for overlapping cuts. |
| `unit` | String | Always runs: the scoring unit the edges are priced in. |
| `winner_value` | Float64 | Winner's value for the edge in the edge's own unit: points for a points edge, a rate for a rate edge. |
| `loser_value` | Float64 | Loser's value for the edge, in the same unit as winner_value. |
| `points_worth` | Float64 | The winner's edge in the sport's scoring unit: the winner's points from the edge less the loser's. Positive favors the winner. |
| `rank` | Int64 | Rank of the edge within the game by points_worth, 1 = largest; equal worths keep the edge list's order. |

`moment`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's MLB game_pk. |
| `play_id` | Int64 | The plate appearance's at_bat_index. |
| `order` | Int64 | The play's position in the game's play order. |
| `period` | Int64 | Period of the play. |
| `clock` | String | Game clock of the play as the source shows it. |
| `team_id` | Int64 | Team of the play: the event's team (hockey), the batting team (baseball), the scoring team (soccer). |
| `text` | String | Play description as the source writes it. |
| `wpa` | Float64 | Home win probability after the play less before it. |
| `winner_wpa` | Float64 | The same change from the winner's side (null on a tie). |
| `home_score` | Int64 | Home score after the play. |
| `away_score` | Int64 | Away score after the play. |
| `rule` | String | max_abs_wpa: the play with the largest absolute win-probability change (earliest on ties); deciding_score where no play has one: the winner's score that put it ahead for good. |

`periods`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's MLB game_pk. |
| `period` | Int64 | Period number, from 1; overtimes follow regulation. |
| `period_label` | String | The inning number, 1-9; an extra inning keeps its number (10, 11, ...). |
| `is_overtime` | Boolean | True for a period after regulation. |
| `home_pts` | Int64 | Home points in the period: its last running score less the previous period's. |
| `away_pts` | Int64 | Away points in the period. |
| `home_cum` | Int64 | Home running score at the end of the period. |
| `away_cum` | Int64 | Away running score at the end of the period. |

`runs`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's MLB game_pk. |
| `team_id` | Int64 | Team that made the run. |
| `points` | Int64 | The side's largest unanswered run: points it scored in a row with no score by the other side (a score correction stays in the run and counts against its side). |
| `start_order` | Int64 | Play order of the run's first score. |
| `end_order` | Int64 | Play order of the run's last score. |
| `start_period` | Int64 | Period of the run's first score. |
| `end_period` | Int64 | Period of the run's last score. |
| `home_score_after` | Int64 | Home score at the end of the run. |
| `away_score_after` | Int64 | Away score at the end of the run. |

`performers`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's MLB game_pk. |
| `team_id` | Int64 | Team of the top performer. |
| `player_id` | Int64 | The side's top performer's player id. |
| `player_name` | String | Always null: the MLB releases carry player ids only. |
| `metric` | String | Always wpa: win probability added, the metric the performer is chosen by. |
| `value` | Float64 | The player's WPA as batter (their side's view) and pitcher (the other side's WPA, negated); ties go to plate appearances. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `re24` has no run expectancy for one of the games' seasons, or for a PA's base-out state (a NaN `re` counts as missing). |

**Example**

```python
import polars as pl
from sportsdataverse.mlb import load_mlb_pbp, load_mlb_re24_matrix, load_mlb_schedule, load_mlb_wpa
from sportsdataverse.mlb.mlb_game_story import mlb_game_story
sched = load_mlb_schedule([2025]).filter(pl.col("detailed_state") == "Final")
story = mlb_game_story(load_mlb_pbp([2025]), sched, load_mlb_wpa([2025]), load_mlb_re24_matrix([2025]))
story["edges"].filter(pl.col("rank") == 1)

# The largest winner-favoring swings

story["moment"].filter(pl.col("winner_wpa") > 0.4)
```

### mlb_injury_risk {#mlb_injury_risk}

`mlb_injury_risk(pitches: 'pl.DataFrame', *, as_of_date: 'Optional[dt.date]' = None, window: 'int' = 5, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Composite pitcher injury-risk index from leakage-safe trailing trends.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Raw pitch frame (from `sportsdataverse.mlb.mlb_statcast_search`). |
| `as_of_date` | `Optional[date]` | `None` | When given, restricts input to `game_date < as_of_date` via `sportsdataverse.mlb.mlb_pitching_constants.as_of_split` before computing trends (an additional leakage boundary on top of the per-appearance trailing-window logic). |
| `window` | `int` | `5` | Trailing-window size passed to `pitcher_appearance_trends`. |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`pitcher`, `game_pk`, `game_date`, `injury_risk_index` — equal-weighted sum of standardized adverse features (`-velo_trend`, `-velo_drop`, `trailing_workload`, `-days_rest`; higher = more risk). Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `pitcher` | Int64 | MLB Advanced Media (MLBAM) id for the pitcher. |
| `game_pk` | Int64 | Game identifier. |
| `game_date` | Date | Calendar date of the game (YYYY-MM-DD). |
| `injury_risk_index` | Float64 | Equal-weighted composite of standardized adverse trailing features (higher = more risk). |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_injury import mlb_injury_risk
out = mlb_injury_risk(raw_pitches)
print(out.sort("injury_risk_index", descending=True).head())
```

### mlb_park_run_factors {#mlb_park_run_factors}

`mlb_park_run_factors(schedule: 'pl.DataFrame', *, seasons_back: 'int' = 3, prior_games: 'float' = 80.0, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Runs scored in each park against its clubs' road games, pulled toward 1.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `DataFrame` |  | Seasons of `load_mlb_schedule`. Each season uses itself and the `seasons_back - 1` before it, as far as they are in the frame. |
| `seasons_back` | `int` | `3` | Seasons in each factor. |
| `prior_games` | `float` | `80.0` | Games of an average park added to each one. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per season and park used that season. | Column | Type | Description | |---|---|---| | season | Int64 | Season | | venue_id | Int64 | MLB venue id | | games | Int64 | Games in the window | | park_factor | Float64 | Runs against an average park, 1 is average |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season. |
| `venue_id` | Int64 | MLB venue id. |
| `games` | Int64 | Games in the window. |
| `park_factor` | Float64 | Runs against an average park, 1 is average. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_schedule, mlb_park_run_factors
mlb_park_run_factors(load_mlb_schedule([2022, 2023, 2024]))
```

### mlb_pitch_era {#mlb_pitch_era}

`mlb_pitch_era(pitches: 'pl.DataFrame', seasons: 'int', *, season_type: 'str' = 'regular', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Combined xERA + SIERA-like estimator (model ③).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Raw pitch frame (from `sportsdataverse.mlb.mlb_statcast_search`), with `game_type`. |
| `seasons` | `int` |  | Season year. |
| `season_type` | `str` | `'regular'` | `"regular"` (default, `game_type == "R"`) or `"postseason"` (`game_type` in `F`/`D`/`L`/`W`). |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`pitcher`, `season`, `x_woba`, `x_era`, `k_pct`, `bb_pct`, `gb_pct`, `siera_like` over the chosen season type's pitches only (see `x_era`). Empty input, or input with no rows of that season type, returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `pitcher` | Int64 | MLB Advanced Media (MLBAM) id for the pitcher. |
| `season` | Int64 | MLB season (4-digit start year). |
| `x_woba` | Float64 | Mean estimated_woba_using_speedangle allowed on batted balls. |
| `x_era` | Float64 | Parametric xERA converted from x_woba via the season's league baselines. |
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
from sportsdataverse.mlb.mlb_pitch_era import mlb_pitch_era
out = mlb_pitch_era(raw_pitches, 2024)
print(out.select("pitcher", "x_era", "siera_like").head())
```

### mlb_pitch_tunneling {#mlb_pitch_tunneling}

`mlb_pitch_tunneling(pitches: 'pl.DataFrame', *, eps: 'float' = 0.01, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-pitch release/plate distance from the previous pitch + tunnel ratio.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pitches` | `DataFrame` |  | Output of `sportsdataverse.mlb.mlb_pitch_features.add_sequence_features` (needs `release_pos_x`/`release_pos_z`, `prev_release_pos_x`/ `prev_release_pos_z`, `plate_x`/`plate_z`, `prev_plate_x`/`prev_plate_z`). |
| `eps` | `float` | `0.01` | Minimum `release_dist` denominator (avoids divide-by-zero). |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

`pitcher`, `game_pk`, `at_bat_number`, `pitch_number`, `release_dist`, `plate_dist`, `tunnel_ratio`. First pitch of a plate appearance (no previous pitch) has null geometry. Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `pitcher` | Int64 | MLB Advanced Media (MLBAM) id for the pitcher. |
| `game_pk` | Int64 | Game identifier. |
| `at_bat_number` | Int64 | Game-level plate-appearance sequence number. |
| `pitch_number` | Int64 | Pitch sequence number within the plate appearance. |
| `release_dist` | Float64 | Euclidean distance between this pitch's release point and the previous pitch's release point. |
| `plate_dist` | Float64 | Euclidean distance between this pitch's plate location and the previous pitch's plate location. |
| `tunnel_ratio` | Float64 | plate_dist / max(release_dist, eps) -- higher means better tunneling (similar release, different result). |

**Example**

```python
from sportsdataverse.mlb.mlb_pitch_features import pitch_features, add_sequence_features
from sportsdataverse.mlb.mlb_pitch_sequencing import mlb_pitch_tunneling
feats = add_sequence_features(pitch_features(raw_pitches))
out = mlb_pitch_tunneling(feats)
print(out.select("tunnel_ratio").describe())
```

### mlb_player_value {#mlb_player_value}

`mlb_player_value(parts: 'pl.DataFrame', schedule: 'pl.DataFrame', *, earlier: 'Optional[pl.DataFrame]' = None, parts_in_total: 'Optional[Sequence[str]]' = None, by_team: 'bool' = True, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Runs above average, runs and wins above replacement, and an 80% range, by player and season.

This number has not passed its own pass rule: see the module's notes before ranking anyone by it.

A replacement player is one outside every club's 13 hitters and 12 pitchers with the most
playing time over the last two seasons. The range is what a resample of the player's games would
give; it does not cover the fitted constants or the fielding model.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `parts` | `DataFrame` |  | One or more seasons of `mlb_player_value_parts`, all with `pitches` or all without. |
| `schedule` | `DataFrame` |  | `load_mlb_schedule` for the same seasons. |
| `earlier` | `Optional[DataFrame]` | `None` | Parts of the two seasons before the first one, read for playing time alone. A season without two seasons before it has null replacement columns until a pooled one covers it. |
| `parts_in_total` | `Optional[Sequence[str]]` | `None` | Parts to add up. The default leaves out `PARTS_LEFT_OUT` where there is fielding, and adds every part where there is none. |
| `by_team` | `bool` | `True` | One row per club a player had that season; `False` gives one row per player. |
| `return_as_pandas` | `bool` | `False` | Return `pandas.DataFrame` instead of polars. |

**Returns**

one row per season, club and player, most wins first. Without fielding the totals and the range end in `_no_fielding`, and the fielding columns are 0. | Column | Type | Description | |---|---|---| | season | Int64 | Season | | team_id | Int64 | MLB club id (only with `by_team`) | | player_id | Int64 | MLB player id | | games | Int64 | Games with any part | | plate_appearances | Float64 | Plate appearances, none for a pitcher at bat | | batters_faced | Float64 | Batters faced | | batting | Float64 | Batting runs, park adjusted | | steals | Float64 | Steal runs | | extra_bases | Float64 | Runs from bases taken on hits and outs | | range | Float64 | Range runs, from outs above average | | double_plays | Float64 | Double-play runs | | arm | Float64 | Outfield arm runs | | framing | Float64 | Framing runs | | throwing | Float64 | Catcher throwing runs | | blocking | Float64 | Catcher blocking runs | | position | Float64 | Runs for the positions played | | pitching | Float64 | Runs prevented | | leverage | Float64 | Runs for the leverage a reliever entered in | | runs_above_average | Float64 | Sum of the parts in the total | | replacement_runs | Float64 | Runs a replacement would have cost in the same playing time | | runs_above_replacement | Float64 | The two together | | wins_above_replacement | Float64 | Those runs over the season's runs per win | | wins_low | Float64 | Low end of the 80% range, null with one game | | wins_high | Float64 | High end of the 80% range, null with one game |

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season. |
| `team_id` | Int64 | MLB club id (only with `by_team`). |
| `player_id` | Int64 | MLB player id. |
| `games` | Int64 | Games with any part. |
| `plate_appearances` | Float64 | Plate appearances, none for a pitcher at bat. |
| `batters_faced` | Float64 | Batters faced. |
| `batting` | Float64 | Batting runs, park adjusted. |
| `steals` | Float64 | Steal runs. |
| `extra_bases` | Float64 | Runs from bases taken on hits and outs. |
| `range` | Float64 | Range runs, from outs above average. |
| `double_plays` | Float64 | Double-play runs. |
| `arm` | Float64 | Outfield arm runs. |
| `framing` | Float64 | Framing runs. |
| `throwing` | Float64 | Catcher throwing runs. |
| `blocking` | Float64 | Catcher blocking runs. |
| `position` | Float64 | Runs for the positions played. |
| `pitching` | Float64 | Runs prevented. |
| `leverage` | Float64 | Runs for the leverage a reliever entered in. |
| `runs_above_average` | Float64 | Sum of the parts in the total. |
| `replacement_runs` | Float64 | Runs a replacement would have cost in the same playing time. |
| `runs_above_replacement` | Float64 | The two together. |
| `wins_above_replacement` | Float64 | Those runs over the season's runs per win. |
| `wins_low` | Float64 | Low end of the 80% range, null with one game. |
| `wins_high` | Float64 | High end of the 80% range, null with one game. |
| `runs_above_average_no_fielding` | Float64 | `runs_above_average` for seasons before 2015, which have no fielding part. |
| `runs_above_replacement_no_fielding` | Float64 | `runs_above_replacement` for seasons before 2015, which have no fielding part. |
| `wins_above_replacement_no_fielding` | Float64 | `wins_above_replacement` for seasons before 2015, which have no fielding part. |
| `wins_low_no_fielding` | Float64 | `wins_low` for seasons before 2015, which have no fielding part. |
| `wins_high_no_fielding` | Float64 | `wins_high` for seasons before 2015, which have no fielding part. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If seasons with and without fielding are mixed, or a part name is unknown. |

**Example**

```python
import polars as pl
from sportsdataverse import mlb
schedule = mlb.load_mlb_schedule([1993, 1994, 1995])
seasons = [
    mlb.mlb_player_value_parts(mlb.load_mlb_pbp([y]), mlb.load_mlb_runners([y]), schedule)
    for y in (1993, 1994, 1995)
]
# Replacement level is measured on the three seasons together.
value = mlb.mlb_player_value(seasons[2], schedule, earlier=pl.concat(seasons[:2]))
```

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
| `season` | Int64 | Season. |
| `game_pk` | Int64 | MLB game id. |
| `player_id` | Int64 | MLB player id. |
| `team_id` | Int64 | MLB club id. |
| `part` | String | Part name. |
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
