<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MLB pitching candidate replay](#mlb-pitching-candidate-replay)
  - [Scoring direction and calibration](#scoring-direction-and-calibration)
  - [Holdout rankings and forward signal](#holdout-rankings-and-forward-signal)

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

Both candidates reduce raw error. Stuff+ barely beats the training mean.
**Hold both candidates.** The following checks leave shipped weights,
scoring constants and `mlb_pitching_models` assets untouched.

## Scoring direction and calibration

Run `python -m tools.models.mlb_pitching.evaluate DOWNLOADS NEW_OUTPUT_DIRECTORY`
after the fit. The comparison checks release and booster hashes, verifies
the candidate split and reproduces both its holdout RMSE and the package's
2024 per-pitch scores. It uses a single feature matrix per model for both
boosters. For each, the runtime formula is `100 - 10 * (prediction - mean) / sd`.
Bundled scores use their published constants, calibrated on the 2024
fixture. Candidates use their own 2015–24 training predictions.

On the full 2024 regular season, `delta_run_exp` averages +1.524 on home
runs, −0.219 on strikeouts and +0.240 on walks. Higher values benefit the
batter. Across pitcher and pitch-type groups with at least 10 pitches,
100 times that mean correlates **−0.99945** by Spearman with Savant's
`run_value_per_100` on 526 matched groups and **−0.99927** on the 42
groups in the existing fixture. Across each of the six pitch types
with at least 20 league matches, correlations range from −0.99933 to
−0.99762. Savant's rate already rewards pitchers.
The tests in `tests/mlb/` compare with that rate as published. Until
December 2026 they negated it, which turned the sign of the correlations below
over and let both bundled models pass. Both now fail and are marked as strict
expected failures (issue #1894). Changing the centering constants cannot
correct the sign.

| 2024 fixture | Pitches | Mean +, bundled → candidate | Spearman vs Savant, bundled → candidate | Floor |
|---|---:|---:|---:|---:|
| Stuff+ | 38,480 | 100.062 → 100.702 | −0.221 → 0.168 | 0.20 |
| Command+ | 38,584 | 99.998 → 100.733 | −0.060 → 0.134 | 0.04 |

Both candidates miss the existing 100 ± 0.5 pitch-level calibration
target. Only candidate Command+ clears its signed directional floor.
These are regression checks. The fixture season entered candidate training
and bundled calibration.

## Holdout rankings and forward signal

On the 2025–26 regular seasons, measure run prevention as
`-100 * mean(delta_run_exp)` on the same eligible pitches as the scores.
This observed rate is a within-season proxy. It includes outcomes and
sequencing outside each model's scope. Each qualified pitcher and pitch
type gets one observation. The minimum is 10 pitches, as in the fixture.

| Model | Year | Groups | Spearman, bundled → candidate | Pitch mean +, bundled → candidate |
|---|---:|---:|---:|---:|
| Stuff+ | 2025 | 3,394 | 0.040 → 0.065 | 98.691 → 100.735 |
| Stuff+ | 2026 | 3,526 | 0.055 → 0.077 | 98.589 → 100.821 |
| Command+ | 2025 | 3,394 | 0.129 → 0.200 | 99.888 → 100.568 |
| Command+ | 2026 | 3,528 | 0.177 → 0.201 | 99.121 → 99.772 |

The pitch means cover all eligible pitches. The evaluator also reports each
pitch type with at least 20 qualified groups. Four-seam Stuff+ falls from
0.114 to 0.035 in 2025 (717 groups) and from 0.134 to −0.009 in 2026
(735 groups), while slider Stuff+ improves in both years.

For pitcher rankings, follow `baseballr-data/docs/models/pitching.qmd`.
Average Stuff+ across a pitcher's pitch-type means equally and Command+
across pitches. Keep all types here. Report pitchers with at least 500
eligible pitches as a volume sensitivity check. The evaluator also includes
all scorers and a 1,000-pitch cut. Use average ranks for ties and give each
pitcher equal weight.

| Model | Year | Pitchers | Rank agreement | Median absolute shift | Shared top ten |
|---|---:|---:|---:|---:|---:|
| Stuff+ | 2025 | 478 | 0.362 | 100 | 2 |
| Stuff+ | 2026 | 469 | 0.420 | 98 | 0 |
| Command+ | 2025 | 478 | 0.653 | 70 | 4 |
| Command+ | 2026 | 469 | 0.665 | 74 | 3 |

For the 324 pitchers qualifying in both years, use the 2025 score to
rank 2026 outcomes. All comparisons below use Spearman correlation.

| Model | Score stability, bundled → candidate | Next-year run prevention, bundled → candidate | Prior run prevention vs next year |
|---|---:|---:|---:|
| Stuff+ | 0.586 → 0.554 | −0.036 → 0.047 | 0.235 |
| Command+ | 0.832 → 0.682 | 0.017 → 0.049 | 0.239 |

Both candidates lose rank stability and show little forward signal.
At 1,000 pitches in both seasons (166 pitchers), candidate forward
correlations are −0.006 and −0.136. Only one transition is available
and these seasons already informed model review. Require new independent
evidence and resolution of the calibration and signed reference issues
before considering any rescore or publication.

The held-out pitcher-side replay uses the 2025 and 2026 Savant reference
tables in `tests/fixtures/mlb_pitching`. Run
`python -m tools.models.mlb_pitching.forward_review DOWNLOADS CANDIDATES OUTPUT`
on a registered pair of UBJs and their cards. The command validates the
UBJs, feature order, partition and eligible counts, compares the predicted
raw RMSE with the recorded values, and exits 1 on a calibration or rank
failure. Use a fresh output directory. No weights are installed or published.

A second 2015–24 fit on December 24 used the same release digests, software
versions, training counts, parameters and season assignments. Its model bytes
and prediction summaries differ. Keep both sets of cards, in `candidates/`
and `candidates/replay/`. The ordered replay below isolates which of these pairs can be reproduced.
The `forward/original` and `forward/replay` fixture directories preserve both
sets of scores, full hashes and decisions. These comparisons reuse holdouts,
so they cannot demonstrate performance on a new season.

| Candidate | 2025 signed rank | 2026 signed rank | 2024 mean + | Forward change, 95% interval |
|---|---:|---:|---:|---:|
| Stuff+ original | 0.060 | 0.013 | 100.702 | +0.083 [−0.047, +0.206] |
| Stuff+ replay | 0.058 | 0.016 | 100.756 | +0.089 [−0.044, +0.218] |
| Command+ original | 0.131 | 0.195 | 100.733 | +0.031 [−0.070, +0.128] |
| Command+ replay | 0.132 | 0.196 | 100.731 | +0.033 [−0.069, +0.128] |

Signed ranks compare each year's scores against unmodified Savant pitcher
rates on 495 and 514 matched arsenals respectively. The larger all-type
sample above measures a different target on the model's own complete pitches.
For the forward intervals, resample the same 324 returning pitchers in
2,000 paired bootstrap draws, always using 2025 scores against 2026 run
prevention. Each interval includes zero. Neither run clears the original
calibration checks, and both Stuff+ fits miss the signed rank floor. Leave
the packaged models and releases unchanged.

**Ordered replay.** Sort regular-season pitches by game, plate appearance
and pitch number before feature generation. Sort the eligible rows again
before constructing each matrix, in ascending season order. A fixed seed
alone cannot pin the events selected by row subsampling. The cards now
record separate digests of the ordered event keys (little-endian int64),
feature matrix and labels (little-endian float32, C order) per season.
These hashes cover the actual booster inputs after eligibility filtering.

```sh
python -m tools.models.mlb_pitching.refit DOWNLOADS FIT_A &&
python -m tools.models.mlb_pitching.refit DOWNLOADS FIT_B --verify-against FIT_A &&
python -m tools.models.mlb_pitching.forward_review DOWNLOADS FIT_B OUTPUT
```

Run the three commands as one shell chain. The second fit writes its files
before comparing them with the first. If either fit or the comparison fails,
the shell stops before forward scoring. A standalone forward report checks
the registered candidate and cannot establish that the two fits matched.
A repeat alone cannot qualify a new candidate. The forward check also
requires the registered card pair and verifies the ordered holdouts
against `candidates/replay/ordered_inputs.json` for the augmented pair.
The two original registration records remain intact.

The full ordered run replicated the December 24 replay UBJs exactly.
Across 324 returning pitchers the maximum changes from those replay
scores were below 0.000000000001. Differences from the earlier pair
remain 5.6734 Stuff+ and 0.0891 Command+. The earlier run did not record
its event ordering, so the cause of that difference remains unproven.

The 2024 means are 100.756 and 100.731. Stuff+ also misses the signed
rank floor in both holdout seasons. The unchanged forward review exits
with status 1. Keep both candidates out of production.
