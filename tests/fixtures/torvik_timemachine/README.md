<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Torvik time-machine fixture](#torvik-time-machine-fixture)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Torvik time-machine fixture

`2025_team_results_daily_slice.zip`: 12 real rows (Houston, Duke, Auburn on 2024-11-01, 2025-01-31,
2025-02-01, 2025-04-10; all 46 columns; Duke's 2025-02-01 row left out and Houston's 2025-01-31 row
repeated, so the tests see a team missing on a day and a duplicate) cut from
`https://barttorvik.com/timemachine/bundles/2025_team_results_daily.zip`, read 2026-12-15, and
re-zipped as the host ships it (one CSV, `2025_team_results_daily.csv`). Used by
`tests/mbb/test_mbb_torvik_timemachine.py` (no network).
