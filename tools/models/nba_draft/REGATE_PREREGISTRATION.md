<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Pre-registration: level and interval re-gate of the NBA pick curves (ACC-2026-0010)](#pre-registration-level-and-interval-re-gate-of-the-nba-pick-curves-acc-2026-0010)
  - [What is already known (prior exposure)](#what-is-already-known-prior-exposure)
  - [Labels](#labels)
    - [Why N = 4 seasons](#why-n--4-seasons)
  - [Windows](#windows)
  - [Design (selected on training classes only)](#design-selected-on-training-classes-only)
  - [Prediction intervals (80% nominal)](#prediction-intervals-80%25-nominal)
  - [Gates (every one required, per gated label)](#gates-every-one-required-per-gated-label)
  - [Ship rule](#ship-rule)
  - [Appended 2026-12-15: result and owner override (the text above is unchanged)](#appended-2026-12-15-result-and-owner-override-the-text-above-is-unchanged)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Pre-registration: level and interval re-gate of the NBA pick curves (ACC-2026-0010)

Committed 2026-12-15, before any new label was built, any curve refit or any new holdout number
computed. Scope: `nba_draft_model` (`draft_value`) and `nba_rookie_projection`, both kept by the owner
(2026-12-15) and re-gated here. If a model fails a gate below, its shipped behavior is left as it is
and the failure is reported. No gate, margin, metric, label or window below changes after a result
exists.

## What is already known (prior exposure)

- Rank on 2016-2019 was scored for every current label (`tests/nba/test_nba_draft_backtest.py`):
  every pick curve ties the pick by construction.
- Level on 2016-2019 was looked at once, in the #1322 review: the `rookie_value` and `soph_value`
  curves sit about 35% below the realized holdout mean, and the total-career curve about 12% above
  it. So the 2016-2019 level gate is not a fresh test for `rookie_value` / `soph_value`. The fresh
  test for them is the 2024-2025 reserve (below).
- Level of the new fixed-horizon label (`value_4y`) has never been computed on any class after
  2015.
- Training-window facts used to write this file (classes 2003-2015 only; nothing after 2015 was
  read): every training class has its full first four and five seasons; the class-mean draft-year
  trend is under 0.6% per year for every label; the class-to-class SD of the class mean, relative
  to the label mean, is 0.41 (`rookie_value`), 0.19 (`soph_value`), 0.14 (`rookie_min`) and 0.16
  (four-season value).

## Labels

- `value_4y` (new, `draft_value`): the shipped per-season box value (`capture_pick_corpus.py`
  `season_values`, regular season) summed over the seasons whose END year is `draft_year + 1`
  through `draft_year + 4`. A season not played counts 0; a pick who never played gets 0.
- `rookie_value`, `soph_value`, `rookie_min`: unchanged corpus definitions (first and second NBA
  seasons played).

### Why N = 4 seasons

- Censoring: the newest holdout class (2019) has seven complete seasons (through 2025-26), so N = 4
  and N = 5 are both uncensored on 2016-2019. N does not trade off against holdout censoring.
- N = 4 is the rookie-scale contract (two guaranteed years and two team options for a first-round
  pick): the window the drafting team controls.
- N = 4 is complete for every class through 2022 (seasons through 2025-26), one class more than
  N = 5. That gives 2020-2022 as a diagnostic window now and fresh classes a year sooner later.
- Known headwind, not adjusted: every 2016-2019 window contains the shortened 2019-20 and / or
  2020-21 seasons and the label is totals-based, as shipped.

## Windows

- Training: classes 2003-2015 (`tests/fixtures/nba_draft/pick_corpus.parquet`).
- Holdout: classes 2016-2019 (240 picks), for the level, MAE, rank and coverage gates.
- Reserve (`rookie_projection` only): the 2024 and 2025 classes, the only unscored reserve. Labels
  from seasons through 2025-26 only; the 2026-27 season is excluded. `rookie_value` on 2024 + 2025;
  `soph_value` on 2024 only, dropping 2024 picks whose first season played is 2025-26 (their second
  season is not observed yet). A 2025 pick who has not played yet is labeled 0, as the corpus labels
  a pick who never played; the count is reported. **The reserve is scored only if both
  `rookie_value` and `soph_value` pass every 2016-2019 gate. Otherwise it stays unscored and
  reserved.**
- Diagnostic (`draft_value`, reported, not gated): `value_4y` level, MAE and coverage on the
  2020-2022 classes. Rank on 2020-2021 was spent in round 2 on a different model; level was never
  scored there.

## Design (selected on training classes only)

Curve family as shipped: `fit_pick_curve.fit_curve` (OLS of the label on `log(pick)` and
`pick/60`, log-only when the two-term fit is not decreasing). Two level designs per label:

- **pooled**: the curve fit on 2003-2015.
- **recent**: the pooled curve times `s = mean(y) / mean(curve)` over the last five fitting classes.

Selection per label on a pseudo-holdout inside training: fit on 2003-2011 (recent window
2007-2011), score 2012-2015, and take the design with the smaller |relative mean bias|. If the two
are within 2 percentage points, take pooled. The selected design is then refit on 2003-2015 and
scored once on the holdout.

## Prediction intervals (80% nominal)

Per pick band (picks 1-14, 15-30, 31-60): `q10`, `q90` = the 10th and 90th percentiles (numpy
linear) of the training residuals `y - fitted` of the selected design on 2003-2015, in that band.
Interval = `[fitted + q10, fitted + q90]`. The endpoint SEs come from a class-clustered bootstrap
of the training classes (B = 2000, seed 20261215) and are recorded.

## Gates (every one required, per gated label)

Gated labels: `draft_value`: `value_4y`. `rookie_projection`: `rookie_value` and `soph_value`
(`rookie_min` is reported, not gated, and gets no interval).

On the 2016-2019 holdout:

1. **Rank**: |Spearman(curve, y) - Spearman(-pick, y)| <= 1e-4 (the existing tie-the-pick gate).
2. **Level**: |mean(curve - y)| / mean(y) <= 0.15.
3. **Accuracy**: MAE(curve) <= 1.02 x MAE(pick-mean baseline). The baseline predicts each pick the
   mean label of that overall pick over the 2003-2015 classes (a slot with no training row takes
   the nearest slot's mean).
4. **Coverage**: the share of holdout picks inside their 80% interval lies in [0.75, 0.85].

On the reserve (only if reached): gates 2 and 4 for `rookie_value` (2024 + 2025) and `soph_value`
(2024).

Reported with every gate, not gated: the 95% two-stage class-clustered bootstrap interval (resample
classes, then picks within class; B = 4000, seed 20261215) of the relative bias, the MAE difference
and the coverage; the pick-mean baseline's own bias; coverage by pick band.

Noise stated in advance: from the training class-mean SDs above, the SD of a four-class mean is
about 21% (`rookie_value`), 10% (`soph_value`) and 8% (`value_4y`). An unbiased `rookie_value`
curve therefore misses the 15% band about half the time on four classes. The band stays at 15%
for every label; it is not widened per label after the fact.

## Ship rule

A model ships its change (the fixed-horizon `value_4y` curve and interval columns for
`draft_value`; interval columns for `rookie_value` / `soph_value`) only if every gated label of
that model passes every gate it reaches. A failing model keeps its current artifact and columns,
and the failure is written up with its numbers. Every number on a shipped card comes from the
committed gate script, never typed by hand.

## Appended 2026-12-15: result and owner override (the text above is unchanged)

Result (`regate_results.json`, commit eff5ee7076d): every gated label FAILED the level gate and passed
the rest, on the 2016-2019 holdout (n = 240).

| label | level: mean bias vs +/-15% | rank | MAE ratio (<= 1.02) | 80% coverage ([0.75, 0.85]) |
|---|---|---|---|---|
| `value_4y` | **-0.284 FAIL** | tie, pass | 0.958 pass | 0.783 pass |
| `rookie_value` | **-0.350 FAIL** | tie, pass | 0.970 pass | 0.800 pass |
| `soph_value` | **-0.270 FAIL** | tie, pass | 0.943 pass | 0.800 pass |

The 2020-2022 `value_4y` diagnostic (reported, never gated) ran 42% low: bias -0.424.

Under the ship rule above, nothing would ship. The owner overrode it twice:

1. **2026-12-15 20:56Z, "Ship the intervals anyway"**: the 80% interval columns ship on
   `nba_draft_model` (`proj_value_4y_p10` / `_p90`) and `nba_rookie_projection`
   (`proj_rookie_value_p10` / `_p90`, `proj_soph_value_p10` / `_p90`).
2. **2026-12-15 23:03Z, "Accept both"**: the two point-level changes those intervals need also ship.
   - (a) The new point column `proj_value_4y`, whose level FAILED (bias -0.284; -0.424 on the
     2020-2022 diagnostic).
   - (b) `proj_soph_value` moves to the selected `recent` curve, the 2003-2015 fit times 1.0468
     (rank unchanged). The rescaled curve's bias is -0.270; the old curve's was -0.303, never gated.

The gates, thresholds and FAIL verdict stand as recorded. Nothing is relabeled a pass, and the
ledger status stays `baseline_tied`. The levels run low (28%, 35% and 27% on 2016-2019; 42% for
`value_4y` on 2020-2022), most likely from era inflation of the box-value label, so read the values
as ranks. Coverage held, but around that low center. The 95% intervals in the results are percentile
bootstraps over 4 classes: reported, never gated.

The overrides do not unlock the 2024-2025 reserve: it stays unscored. The 2020-2022 `value_4y`
level is spent, so the next fresh `value_4y` window is the 2023 class, once its fourth season ends.
