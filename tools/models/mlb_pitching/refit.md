<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MLB pitching candidate replay](#mlb-pitching-candidate-replay)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# MLB pitching candidate replay

Download the twelve `mlb_statcast_{year}.parquet` assets from the
[Statcast release](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_statcast).
Run `python -m tools.models.mlb_pitching.refit DOWNLOADS NEW_OUTPUT_DIRECTORY`.
The trainer verifies the digests in `partition.json`, fits both models, saves their
UBJs privately and checks predictions after reloading. The cards in `candidates/`
record this run. Compare within the recorded Python package versions.

All 8,150,993 regular-season pitches enter preprocessing. Each model uses
complete finite features and run values. Stuff+ uses pitcher-season physics
z-scores and Command+ uses the runtime location and fixed categorical encoding.
The z-scores include the pitcher's entire season, making this retrospective.
The target is Savant's batting-side change in run expectancy. Training covers
2015–24, with 6,525,274 eligible pitches for Stuff+ and 6,683,487 for Command+.
Both retain the 400-tree recipe. The training predictions supply centering
and scale. No holdout result is used for early stopping or centering.

On the same eligible pitches, compare raw run-value RMSE to the bundled 2023
models. The full holdout includes 1,420,572 Stuff+ and 1,424,013 Command+ pitches.

| Model | Season | Bundled | Candidate | Training mean |
|---|---|---:|---:|---:|
| Stuff+ | 2025 | 0.229885 | 0.225178 | 0.225209 |
| Stuff+ | 2026 | 0.228834 | 0.224412 | 0.224445 |
| Command+ | 2025 | 0.222664 | 0.221668 | 0.225169 |
| Command+ | 2026 | 0.221476 | 0.220527 | 0.224429 |

Both candidates improve RMSE on these seasons. Stuff+ barely improves on
the training mean. Review pitcher-level rankings, calibration and existing
oracle gates before any promotion. These records do not change the shipped
weights, scoring constants or `mlb_pitching_models` assets.
