<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [cfb_special_teams_phase fixtures: provenance](#cfb_special_teams_phase-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# cfb_special_teams_phase fixtures: provenance

| file | rows | source | notes |
|---|---|---|---|
| `fbs_st_plays_2025.parquet` | 17,873 | `cfbfastR-cfb-data` @ `08c9bf33b` (2026-12-25, the same files as the `espn_cfb_pbp` release that day): `cfb/pbp/parquet/play_by_play_2025.parquet` joined to `cfb/cfb_schedules/parquet/cfb_schedules_2025.parquet` (both divisions `fbs`) | The punt, kickoff and FG rows (garbage time kept, so the filter is exercised), down-selected to the 13 columns `cfb_special_teams_phase` reads plus `type.text` (a test pins the phase signs on return touchdowns), and `season` and `start.yardsToEndzone`, which score the field goals tried before fourth down (212 rows, 211 with a spot). |
| `halves.parquet` | 12,520 | `tools/fit_cfb_special_teams_phase.py --data-repo <cfbfastR-cfb-data>` on 2014-2025, same data commit (its `halves.csv`, stored as parquet) | Per season, phase, half (odd / even game of the rated team) and team: raw EPA per opportunity, opportunities, and the half's league mean. `tests/tools/test_fit_cfb_special_teams_phase.py` re-derives `_K_PHASE` and the gate verdicts from it. |
| `fg_kickers.parquet` | 2,092 | same run (its `fg_kickers.csv`) | Per season, kicker and team: attempts, raw makes over expected per attempt, the sum of p (1 - p), the sum of makes minus expected, and the season's league mean. The same test re-derives `_FG_KAPPA` from it. |
