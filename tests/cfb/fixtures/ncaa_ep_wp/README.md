<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`ncaa_ep_wp` fixtures](#ncaa_ep_wp-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# `ncaa_ep_wp` fixtures

Real games used by `tests/cfb/test_cfb_ncaa_ep_wp.py` to gate `add_ep_wp` (the NCAA cfbfastR frame's EP / WP)
against the ESPN processor (`CFBPlayProcess`) on the same games. Captured 2026-12-13 by `record_fixtures.py`
(sdv-py 37cdc64 plus the `cfb_ncaa_ep_wp` module).

| stats.ncaa.org contest | ESPN game | season | game | note |
|---|---|---|---|---|
| 5336664 | 401628449 | 2024 | FIU at Indiana | regulation |
| 5336767 | 401628538 | 2024 | Northwestern at Purdue | overtime (NCAA prints no OT snaps; synthesized OT rows) |
| 1735311 | 401112223 | 2019 | Army at Michigan | double overtime |
| 1735920 | 401112224 | 2019 | Michigan at Wisconsin | regulation; a two-point try written "attempt ... good" |
| 5336765 | - | 2024 | Illinois vs Purdue | NCAA payload only, for the rule tests: two onside kicks the kicking team recovers |
| 689482 | - | 2013 | Stony Brook at Buffalo | NCAA payload only, for the rule tests: five overtimes printed, OT drives titled "0 - 0" |

- `ncaa_<contest>.json.gz`: the ncaa-mfb-football-raw payload (`mfb/json/<contest>.json.gz`), cut to the keys
  `to_cfbfastr` reads: `contest_id`, `season`, `espn_game_id`, `pbp`, `drives`, `linescore`, `drive_titles`,
  `scoring_summary`.
- `espn_reference.parquet`: the ESPN processor's output for the four games (`run_processing_pipeline` with
  fourth-down and two-point probabilities off), keyed by `espn_game_id`: period, clock, offense is home, down,
  distance, yards to goal, play type, `kickoff_play`, and the start, end and change of EP and WP:
  `EP_start` / `EP_end` / `EPA` as `ep_before` / `ep_after` / `EPA`, and `wp_before_naive` /
  `wp_after_naive` / `wpa_naive` as `wp_before` / `wp_after` / `wpa`. Re-captured 2026-12-13 with the end
  states; the start columns are unchanged. Re-captured again 2026-12-13 with the overtime drive EP
  (`cfb_wp_overtime.ot_drive_ep`): only overtime EP rows changed (26 overtime rows; regulation EP and every WP
  equal; EPA also moved on 148 regulation rows, by at most 2.4e-7, float32 rounding cleared by
  re-deriving EPA as ep_after - ep_before), and the overtime gates were re-derived from the new values.

Snaps and kickoffs are matched on period, offense side, kind (snap, kickoff, or a stoppage row such as a
timeout or period marker), down, distance (goal to go as yards to goal) and yards to goal (a kickoff on side
alone), then the nearest clock within 180 s (NCAA pages print the clock on only some snaps); when several
NCAA rows find one ESPN row the nearest clock keeps it. ESPN files a try on its touchdown's row, so an NCAA
touchdown adds the EPA and WPA `add_ep_wp` returned for the try printed after it. The gates (match rate,
matched count, r and MAE of start, end and change of EP and WP, and the bias of start EP and WP: both
bounded in size, EP's also keeping its sign when above 0.001) are the values observed at capture, rounded
toward the measured side. The ESPN rows left unmatched are
pinned by (period, clock, down, distance, yards to goal); a new one fails the test. 1735311's overtime snaps
have their own gate; 5336767's synthesized overtime rows are compared per possession.

Re-record with `uv run python tests/cfb/fixtures/ncaa_ep_wp/record_fixtures.py <ncaa-mfb-football-raw path>`
from a box with ESPN access; re-derive the gates from the new values, never loosen them to pass.
