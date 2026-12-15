<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nfl_adjusted_breakdowns fixtures: provenance](#nfl_adjusted_breakdowns-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nfl_adjusted_breakdowns fixtures: provenance

| file | rows | source | notes |
|---|---|---|---|
| `split_half_by_season.csv` | 960 | `tools/fit_nfl_adjusted_breakdowns.py --pbp-dir <nfl-data>/out/reprocess_model_pbp` on 2014-2025, sdv-py branch `feat/nfl-producer-twins` (the module as committed with it), on the 2026-12-05 `nfl_model_pbp` reprocess (regular season only) | Per season, breakdown, side and value (raw / adj): teams in both halves, split-half `r`, Spearman-Brown `sb`, the halves' covariance and mean variance, the harmonic-mean half play count `h` and the noise per play; the college fitter's table, column for column. `tests/tools/test_fit_nfl_adjusted_breakdowns.py` re-derives `_PUBLISHED` from it. |
