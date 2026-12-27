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
order before filtering for ties. The older team-keyed report used a different vintage
of the play data. All 1,391 rows use the drive formula here, including 12 shootout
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

Reconcile the two vintages and evaluate a later season with
`python -m tools.validation.cfb_overtime_cohorts`. The original #626 source,
fixture and `wp_ot_reach.card.json` at `408a21e9cbb` produced
`opening_626.csv`. To reproduce it, call that revision's `ot_live_wp(*ot_inputs(f))`
on its `overtime_2022_2025.parquet`, sort by game and play number, keep the first
eligible row per game, period and side, then keep tied second possessions.
Within each decided game, grouping by `won` identifies the side and independently
recovers the same starts as grouping by `ot_second`. No outcome enters a prediction.

The original sample has 38 starts (29 wins, predicted 0.88292). It shares 37
game-periods with the current 41, four with changed play numbers. On the earliest
eligible second snap, game 401404065 now trails by seven. Games 401525831 and
401525905 previously lacked possession order, 401634106 changed sides and
401643724's opening margin changed from −7 to zero. All five changes occur in OT1.

`overtime_2026.parquet` comes from `tools.fit_cfb_wp_overtime.load_states` on the
[producer snapshot](https://github.com/sportsdataverse/cfbfastR-cfb-data/tree/124782b99736/cfb)
with `range(2026, 2027)` and the fitter's period, field position and distance
filters. Retain the same columns as the 2022–25 fixture except the unused booster
output and add `start.pos_team.id` for a direct side check. There are 471 eligible
snaps in 38 final games as of this snapshot. No new model was fit.

| Tied second starts | Starts | Games | Wins | Predicted minus observed | 95% interval |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original 2022–25 | 38 | 36 | 29 | +0.11976 | −0.00667 to +0.25640 |
| Current 2022–25 | 41 | 39 | 31 | +0.10409 | −0.01724 to +0.23563 |
| Separate 2026 snapshot | 6 | 6 | 5 | −0.01607 | −0.17220 to +0.26324 |

Intervals use 10,000 game-cluster bootstrap draws with seed 633. The 2026 starts
all begin at the 25 in OT1. They do not test the 17 inside-the-25 starts, three
forced-try periods or two shootout-period starts from 2022–25. One 2026 start
is level despite a prior score. Keep the weights and all regulation checks intact.
A replacement needs independent support for an improvement and no regression
on the fourth-quarter sample.

To check a replacement without changing the holdout, run
`python -m tools.validation.cfb_overtime_cohorts --release-root ROOT`.
Place the unmodified `espn_cfb_pbp` file at
`ROOT/pbp/parquet/play_by_play_2026.parquet` and the `cfb_schedules`
release named `cfb_schedules_2026.parquet` at
`ROOT/schedules/parquet/cfb_schedule_2026.parquet`. Compare SHA-256
against the release metadata. Only previously unseen game IDs count as
independent. Reconcile missing or revised snaps separately. The report
lists additional tied second starts with their state and separates their
game-cluster intervals from the full 2026 sample.

On 25 December 2026, the 24 December public play-by-play
(`0de17225d256`) and schedule (`09b000de0504`) reproduced every one of
the 471 states above. No independent start was added. Do not interpret
a repeated snapshot as an additional six observations.

**Second overtime possession audit for #633.** Generate `ot2_2022_2025.csv` with
`python -m tools.validation.cfb_overtime_possessions DATA/cfb RAW/cfb/json/raw ot2_2022_2025.csv`.
DATA is `cfbfastR-cfb-data@0f0298fdb536` and RAW is `cfbfastR-cfb-raw@1b2d45a4b63d`.
The audit starts with the 152 games with published overtime plays. It keeps
each game with a published OT2 play or an independent sixth linescore.
It includes all 45 games with OT2 in the holdout parquet. The 36 IDs used
for the original issue's 11/36 count were unavailable, so these counts
describe the larger, reproducible set. They do not estimate a calibration gap.

| Season | Games | Published both sides | Replay both | Replay one | Replay neither |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2022 | 16 | 12 | 14 | 1 | 1 |
| 2023 | 14 | 6 | 8 | 4 | 2 |
| 2024 | 16 | 6 | 13 | 2 | 1 |
| 2025 | 14 | 9 | 9 | 5 | 0 |

Each side's opening ID is the first captured play in the derived period,
including down-zero scoring records and excluding timeouts, end markers
and penalties. The points come from the header. Score IDs come separately
from `scoringPlays` and can differ from drive IDs. The per-side score IDs
use the scoring team's ID, never the possession inferred from the drive.
Of the 20 sides without an opening play across 16 games, eight have both a
score and a ledger entry, one has points alone (Georgia in 401628439), and
11 have neither. None of these cases authorizes inferring an opening play. A blank opening ID
means that the play feed cannot verify the team's series. No repeated OT
play IDs were found. Eleven games gained the other side or both, including
401525529's recovered reply. For the remaining cases:

- **No OT2 drive plays** in 401416595, 401520331, 401532612 and 401643846.
  The scores are in the separate ledger.
- **One team's score is missing from the plays** in 401405146 and 401525549.
  In 401628439 both teams have six points in OT2 but the scoring ledger and
  plays omit Georgia's OT2 touchdown.
- **Defensive stop without a captured reply** in 401532574. The interception
  result has only an end marker. No other case establishes a defensive
  return ending the period before the opponent needed a possession.
- **Only the winner's scoring side is captured** in 401525495, 401525905,
  401677182, 401752740, 401754525, 401754543, 401756916 and 401762432.
  In 401752740 the drive endpoints and linescores locate Missouri's lone
  score in OT2. In 401754525 the provider swaps field-goal and end-marker
  descriptions. In 401762432 the OT1 tying kick sits under a drive marked
  missed. Neither contradiction supplies another OT2 snap.

`ot2_ncaa_drives.csv` supplements the ESPN ledger with the 20 missing sides.
The source is `ncaa-mfb-football-raw` at `1028ffb6eadadbe4c22ad52cd15da106695d5b01`.
Contest IDs match the 2022–25 drive tables in `ncaa-mfb-football-data` at
`e95e035c0e9eea6805ec6d25010d276bfe10a3ed`. The four mapping columns are
`game`, `contest_id`, `team_id` (ESPN team from the summary) and `team`
(the NCAA name checked against the ESPN team). Reproduce the remaining
columns with the following command and compare the resulting CSV.

```sh
python -m tools.validation.cfb_overtime_ncaa "$NCAA_RAW/mfb/json" \
    tests/cfb/fixtures/wp_overtime/ot2_ncaa_drives.csv > check.csv
```

For contest 6081032 the NCAA team map reverses Texas and Arizona State.
The fixture keeps both identifiers. The Arizona State drive ended in an
interception and the Texas drive in a touchdown. The 20 drive records
corroborate field position and outcomes, but none has a matching play
in that archive. Never substitute a drive summary for an opening snap.
