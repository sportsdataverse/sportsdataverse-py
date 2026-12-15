<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [CFB overtime WP refit: gate record](#cfb-overtime-wp-refit-gate-record)
  - [Gates](#gates)
  - [Overtime snaps, before (base) and after (head)](#overtime-snaps-before-base-and-after-head)
  - [End of each half (regulation, unchanged by this refit), 2022-25](#end-of-each-half-regulation-unchanged-by-this-refit-2022-25)
  - [Regulation -> overtime seam (397 reprocessed overtime games tied at the horn, 2014-25)](#regulation---overtime-seam-397-reprocessed-overtime-games-tied-at-the-horn-2014-25)
  - [Fourth-down spot-check (152 reprocessed overtime games)](#fourth-down-spot-check-152-reprocessed-overtime-games)
  - [q booster: CUDA vs CPU (record only; the shipped booster is kept)](#q-booster-cuda-vs-cpu-record-only-the-shipped-booster-is-kept)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# CFB overtime WP refit: gate record

Run 2026-12-15T15:38:28.632945+00:00 on `72a3701c7f2fb785f0c76abde69e745331115afd` against base `6ae0045e79b536e63905a85073a0d58c34573545`. **Passed: True.** JSON: `tools/validation/reports/cfb_wp_overtime_gate_2026_12_15.json`.

**Read the holdout with this in mind.** The impossible-state rule and the spread/10 drive term were chosen while 2004-21 and 2022-25 overtime snaps were both being looked at (the alternatives, a second_level drive column and a shrink of level states, were rejected partly on 2022-25). Only the fitted numbers (the spread coefficients and the bound) are 2004-21-only. The 2014-21 rows below improve the same way and are the cleaner evidence for the design; the 2022-25 rows are the cleaner evidence for the fit.

## Gates

| gate | passed | evidence |
|---|---|---|
| second_level_gap_shrinks | True | `{"base": 0.0824, "head": -0.0391}` |
| tied_gap_shrinks | True | `{"base": 0.0754, "head": 0.0475}` |
| holdout_logloss_not_worse | True | `{"base": 0.63453, "head": 0.60542}` |
| second_level_possession_gap_shrinks | True | `{"n": 39, "won": 0.7436, "base": 0.8833, "head": 0.8561}` |
| holdout_ece_not_worse | True | `{"base": 0.0734, "head": 0.0326}` |
| live_bound_interior | True | `{"value": 0.0603, "base": 0.1}` |
| card_overtime_ceilings | True | `{"brier": 0.21073, "logloss": 0.60536, "ceilings": {"brier": 0.2108, "logloss": 0.6054, "previous_brier": 0.22276}}` |
| regulation_unchanged | True | `{"max_abs": 0.0}` |
| shipped_boosters_unchanged | True | `{"wp_ot_reach_sha256": "89f1239f0349602f6a24b9de463504587fd897289f73a469e25434ec588bd638"}` |
| overtime_drive_ep_unchanged | True | `{"max_abs_diff": 0.0, "states": 96}` |
| regulation_unchanged_in_the_processor | True | `{"rows": 73857, "games": 404, "wp_before_max_abs_diff": 0.0, "wp_after_max_abs_diff_off_the_seam_row": 0.0, "seam_rows_changed": 401}` |
| regulation_fourth_down_unchanged | True | `{"decisions": 2808, "recommendation_changed": 0, "go_wp_max_abs_diff": 0.0}` |
| seam_shrinks | True | `{"base": {"mean_abs": 0.0657, "p90_abs": 0.1425, "max_abs": 0.5414, "games_over_0.10": 79}, "head": {"mean_abs": 0.0278, "p90_abs": 0.0742, "max_abs": 0.2419, "` |
| overtime_timeout_spikes_gone | True | `{"base": {"n": 281, "over_0.10_off_the_next_snap": 27, "max_abs": 0.4607}, "head": {"n": 281, "over_0.10_off_the_next_snap": 0, "max_abs": 0.0102}}` |

Reported, not gated: holdout Brier change (head - base) -0.008658, game-clustered 95% CI [-0.024587, 0.006133] over 147 games. It covers 0: that many overtime games cannot resolve a change this size.

## Overtime snaps, before (base) and after (head)

| window | slice | n | Brier base | Brier head | log loss base | log loss head | ECE base | ECE head |
|---|---|---|---|---|---|---|---|---|
| 2014-21 | all | 3470 | 0.22573 | 0.21934 | 0.64737 | 0.62544 | 0.0506 | 0.0253 |
| 2014-21 | OT1 | 3009 | 0.22731 | 0.21943 | 0.65198 | 0.62552 | 0.0627 | 0.0327 |
| 2014-21 | OT2 | 346 | 0.20504 | 0.21285 | 0.59395 | 0.61208 | 0.0549 | 0.0659 |
| 2014-21 | OT3+ | 115 | 0.24666 | 0.23641 | 0.68762 | 0.66358 | 0.1751 | 0.1516 |
| 2022-25 | all | 1379 | 0.21941 | 0.21076 | 0.63453 | 0.60542 | 0.0734 | 0.0326 |
| 2022-25 | OT1 | 1171 | 0.22079 | 0.21643 | 0.63731 | 0.61934 | 0.0798 | 0.0458 |
| 2022-25 | OT2 | 208 | 0.21166 | 0.17879 | 0.61888 | 0.52706 | 0.116 | 0.0657 |

| window | gap (pred - won) | base | head |
|---|---|---|---|
| 2014-21 | tied_gap | 0.0306 | -0.0171 |
| 2014-21 | second_level_gap | 0.1403 | -0.0449 |
| 2022-25 | tied_gap | 0.0754 | 0.0475 |
| 2022-25 | second_level_gap | 0.0824 | -0.0391 |

## End of each half (regulation, unchanged by this refit), 2022-25

| slice | n | Brier | ECE | mean pred | won |
|---|---|---|---|---|---|
| Q2_last_2m | 30737 | 0.11993 | 0.0156 | 0.5144 | 0.5125 |
| Q2_2_5m | 21271 | 0.11918 | 0.0132 | 0.5171 | 0.515 |
| Q4_last_2m | 19359 | 0.07021 | 0.0169 | 0.3935 | 0.4007 |
| Q4_2_5m | 22744 | 0.06002 | 0.0045 | 0.4729 | 0.4754 |

## Regulation -> overtime seam (397 reprocessed overtime games tied at the horn, 2014-25)

| code | mean abs | p90 | games > 0.10 | OT Timeout rows > 0.10 off the snap |
|---|---|---|---|---|
| base | 0.0657 | 0.1425 | 79 | 27 of 281 |
| head | 0.0278 | 0.0742 | 21 | 0 of 281 |

## Fourth-down spot-check (152 reprocessed overtime games)

Regulation: 2808 decisions, 0 recommendations changed, max |d go_wp| 0.0. Overtime: 161 decisions, 13 with no board (impossible states), 3 recommendations changed among the rest; |d go_boost| median 0.29 pp, max 3.045 pp.

- 401411172 play 189: go (go 0.3161, FG 0.3101) -> field_goal (go 0.3302, FG 0.3335)
- 401531918 play 189: go (go 0.3216, FG 0.3174) -> field_goal (go 0.3446, FG 0.3542)
- 401532574 play 203: go (go 0.3681, FG 0.3488) -> field_goal (go 0.4596, FG 0.4708)

## q booster: CUDA vs CPU (record only; the shipped booster is kept)

| run | device | sha256 | Brier | log loss |
|---|---|---|---|---|
| cuda_1 | cuda | `914a5bd1f80c` | 0.03869 | 0.15713 |
| cuda_2 | cuda | `914a5bd1f80c` | 0.03869 | 0.15713 |
| cpu | cpu | `3896e4cca8de` | 0.03867 | 0.15702 |
| shipped | cpu (2026-12-01 fit) | `89f1239f0349` | 0.03868 | 0.15708 |

CUDA runs identical: True; CUDA vs CPU max |dp| 0.1424; CPU refit vs shipped max |dp| 0.1062.
