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
| 689482 | - | 2014 | Stony Brook at Buffalo | NCAA payload only, for the rule tests: five overtimes printed, OT drives titled "0 - 0" |

- `ncaa_<contest>.json.gz`: the ncaa-mfb-football-raw payload (`mfb/json/<contest>.json.gz`), cut to the keys
  `to_cfbfastr` reads: `contest_id`, `season`, `espn_game_id`, `pbp`, `drives`, `linescore`, `drive_titles`,
  `scoring_summary`.
- `espn_reference.parquet`: the ESPN processor's output for the four games (`run_processing_pipeline` with
  fourth-down and two-point probabilities off): period, clock, offense is home, down, distance, yards to goal,
  play type, `EP_start` (as `ep_before`) and `wp_before_naive` (as `wp_before`), keyed by `espn_game_id`.

Plays are matched on period, offense side, down, distance (goal to go as yards to goal) and yards to goal,
then the nearest clock within 180 s (NCAA pages print the clock on only some snaps). The match-rate,
correlation and MAE gates in the test are the values observed at capture, rounded toward the measured side.

Re-record with `uv run python tests/cfb/fixtures/ncaa_ep_wp/record_fixtures.py <ncaa-mfb-football-raw path>`
from a box with ESPN access; re-derive the gates from the new values, never loosen them to pass.
