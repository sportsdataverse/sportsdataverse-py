<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [WP overtime holdout rows](#wp-overtime-holdout-rows)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# WP overtime holdout rows

Written by `tools/fit_cfb_wp_overtime.py --fixture-dir tests/cfb/fixtures/wp_overtime`
from the published `cfbfastR-cfb-data` play-by-play (`cfb/pbp/parquet/play_by_play_{season}.parquet`)
and schedules (`home_winner`, final games only), seasons 2022-2025. That is the holdout: the
overtime correction is fitted on 2004-2021 only.

- `tied_last_2m_2022_2025.parquet`: fourth-quarter scrimmage snaps with the score tied and
  `start.adj_TimeSecsRem <= 120`. It holds the WP feature columns (`model_vars.wp_start_columns`),
  the published pre-fix `wp_before` / `wp_before_naive` (the regulation booster's output), and
  `won` (the team with the ball won).
- `q4_one_score_2022_2025.parquet`: every fourth-quarter scrimmage snap within eight points
  (43,182 rows, 1,830 games), with the WP feature columns, the published `wp_before` and `won`.
  The correction must hold or improve calibration across all of it, not only in tied states.
- `overtime_2022_2025.parquet`: overtime scrimmage snaps (`period >= 5`, 1 to 99 yards to go). It
  holds the margin, down, distance, yards to goal, pregame spread, `ot_second` (the team is second
  in its period, by the rule in `cfb_wp_overtime.ot_first_team`), `first_scored` (the period's first
  team has scored on an earlier row, `cfb_wp_overtime.ot_first_scored`), the booster's `wp_before`,
  and `won`. Rebuilt 2026-12-15 by `--overtime-only` from the 2026-12-14 publish (1,391 rows); the
  two regulation files above are the 2026-12-01 fit's and an overtime-only refit leaves them alone.
  `ot_second` and `first_scored` were recomputed in place 2026-12-15 when `ot_first_team` stopped
  requiring a down of 1-4 (periods ESPN files as scoring rows at down 0): 18 rows of 12 games moved,
  nothing else in the file did. The card's holdout metrics are the refit's, on the earlier labels.

`tests/cfb/test_cfb_wp_endgame.py` scores these rows through the shipped runtime
(`cfb_wp_overtime.adjust_wp` / `ot_live_wp`). A change to the overtime algebra or its
constants therefore shows up there, not only in the card.

[Issue #633](https://github.com/sportsdataverse/sportsdataverse-py/issues/633) measured the first snap
of a possession. The runtime test selects the first eligible row for each game, period and possession
order before filtering for ties. This fixture stores order only, so the cohort differs from the older
team-keyed report with 38 starts. All 1,391 rows use the drive formula here, including 12 shootout
rows, as in the card evaluation. These are reused evaluation data, not a fresh holdout.

| Second team level | Snaps | Predicted | Won | Gap |
| --- | ---: | ---: | ---: | ---: |
| All snaps | 193 | 0.76382 | 0.80311 | −0.03929 |
| All snaps, first team did not score | 124 | 0.89119 | 0.88710 | +0.00410 |
| Opening snaps | 41 | 0.86018 | 0.75610 | +0.10409 |
| Opening snaps, first team did not score | 37 | 0.89452 | 0.78378 | +0.11073 |

The opening-snap residual remains open. The separate all-snap test retains its tighter 0.040 band.
The current runtime scores Brier 0.20841 and log loss 0.60022 on these rows. The card records the
earlier labels. Its bounded fit chose 0.0603 inside (0, 0.49). Forced tries are exercised separately
in `test_cfb_wp_overtime_forced_try.py`. No refit follows from this comparison.
