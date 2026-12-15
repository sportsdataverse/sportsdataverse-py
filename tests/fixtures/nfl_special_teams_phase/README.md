<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nfl_special_teams_phase fixtures: provenance](#nfl_special_teams_phase-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nfl_special_teams_phase fixtures: provenance

| file | rows | source | notes |
|---|---|---|---|
| `halves.parquet` | 3,072 | `tools/fit_nfl_special_teams_phase.py --pbp-dir <nfl-data>/out/reprocess_model_pbp` on 2014-2025, sdv-py branch `feat/nfl-producer-twins`, on the 2026-12-05 `nfl_model_pbp` reprocess (regular season only); its `halves.csv`, stored as parquet with the college fixture's dtypes | Per season, phase, half (odd / even game of the rated team) and team: raw EPA per opportunity, opportunities, and the half's league mean (12 seasons x 4 phases x 2 halves x 32 teams). `tests/tools/test_fit_nfl_special_teams_phase.py` re-derives `_K_PHASE` and the gate verdicts from it. |
| `fg_kickers.parquet` | 540 | same run (its `fg_kickers.csv`) | Per season, kicker and team: attempts, raw makes over expected per attempt, the sum of p (1 - p), the sum of makes minus expected, and the season's league mean. The same test re-derives `_FG_KAPPA` from it. |
