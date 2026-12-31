# Stuff+ and Command+ with features that differ between pitchers: the rule, written before any fit

Written December 31, 2026, before any model below was fitted. Issues #1093 and #1894. Nothing here ships: a pass is a
proposal for the owner, and no packaged booster, constant or release changes.

## What is already known, and why this study is not that one again

`tools/models/mlb_pitching/refit.md` (December 24) refitted the shipped recipe on all of 2015 to 2024 and declined it:
Stuff+ barely beat predicting the average, and its signed ranks stayed under the floor. So a small, workhorse-only
corpus was not the whole problem. The suspicion tested here is the **features**. All seven Stuff+ inputs are z-scores
within one pitcher and season (`pitch_features`), so a pitcher who throws 100 mph and one who throws 88 both average
zero on `velo_z`. Such a model can say how a pitch differs from the same man's other pitches, not whose pitch is
better. Command+ has another gap: it takes `abs(plate_x)`, so it cannot tell inside from outside.

## Data

`mlb_statcast_{season}.parquet` from the public `mlb_statcast` release, checked against the digests in
`tools/models/mlb_pitching/partition.json`. Regular season only. 2015 to 2026 are all there; nothing is scraped.

| Part | Seasons | Use |
|---|---|---|
| Training | 2015 to 2022 | fitting, and the table behind the smoothed label |
| Tuning | 2023 | choosing one setup per model, and the centre and spread of the Plus scale |
| Holdout | 2024 | scored once, after the choice is written to `selection.json` and committed |
| Not read | 2025, 2026 | already looked at in three reviews of the earlier candidates, so they cannot be a clean test |

Why 2024: both existing checks are written on it, and no refit has been scored on it out of sample (it was in the
earlier candidates' training). It is **not spotless**: the shipped models' scores on 42 of its arsenals are known, and
that is what opened issue #1894. No result of any model with the new features on it is known. 2027 will be the first
season nobody has seen.

**Pitchers:** the 15 pitchers of the 2024 check are dropped from training and tuning, so they stay pitchers the model
has never seen. Holdout results are also given for pitchers with no pitch in training or tuning.

## Models

Every booster is XGBoost with squared error, seed 1093, rows sorted by game, plate appearance and pitch.

**Stuff+, new inputs** (no location, no count, no pitch type name): speed, spin rate, horizontal and vertical movement,
release side, release height and extension **as measured**, with sides mirrored for left-handers; and speed, horizontal and
vertical movement minus the same pitcher's main fastball that season (his most used of FF, SI and FC, or his fastest
pitch type if he throws none).

**Command+, new inputs:** `plate_x` signed so that positive is away from the batter, `plate_z_norm`, whether the pitcher and
batter have the same hand, balls, strikes and the shipped pitch type code.

**Setups tried on 2023, and no others** (8 for each model):

- label: Savant's `delta_run_exp`, or a smoothed one: its training average by count and result of the pitch, with balls in
  play split into 20 equal groups by expected wOBA. The smoothed label takes out fielding, luck on contact and runners;
- training seasons: 2015 to 2022, or 2020 to 2022 (one tracking system);
- size: 400 trees of depth 4 at rate 0.05 (the shipped recipe), or 600 of depth 6 at 0.03 with at least 2,000 pitches a leaf.

**Choice:** the highest Spearman correlation on 2023 between an arsenal's mean score and its real runs saved per 100
pitches (`-100 * mean(delta_run_exp)`), over arsenals of 400 pitches or more (about the smallest in Savant's table).
Then one extra fit of the chosen Stuff+ setup without the two release-point inputs, reported and not selectable: those can
act as a pitcher's fingerprint.

The chosen booster is frozen as fitted. It is not refitted with 2023.

**Compared with:**

1. the shipped model;
2. the pitch type's average `delta_run_exp` in training (for Command+, by pitch type and count);
3. the shipped recipe and inputs on the training seasons above, all pitchers. It separates the corpus from the features.

The scale is `100 - 10 * (prediction - centre) / spread`, with the mean and standard deviation of the predictions on all
2023 pitches. Every model is scored on the same pitches: those complete for the shipped inputs and the new ones.

## The holdout, scored once

1. **The existing checks, unchanged,** on the committed 2024 file of 15 pitchers: pitch mean 100 ± 0.5; Spearman against
   Savant's `run_value_per_100` on arsenals of 10 pitches or more, at least +0.20 for Stuff+ and +0.04 for Command+; and for
   Command+ the corner pitch above the middle one.
2. **The league:** the same correlation over every arsenal of the season in Savant's 2024 table.
3. **Pitch level:** RMSE against `delta_run_exp`.
4. **New pitchers:** correlation with real runs saved over arsenals of 100 pitches or more by pitchers never seen before.

Ranges are 95%, from 2,000 resamples of whole pitchers, seed 1093. Differences between models use the same draws.

**Better** means all of these hold for a model. Each model is judged alone:

- a. every existing check passes;
- b. on the league, the range of the gain in correlation over the shipped model is above zero, and so is the range over the
  pitch type average;
- c. RMSE is below the pitch type average's;
- d. for new pitchers, the range of the correlation is above zero.

Anything less is a fail, and is written down as one. The holdout is not scored again after a change.

**Reported beside it, outside the verdict:** the correlation within pitch types; the 2023 score against 2024 runs saved
for pitchers with 500 pitches in both years, beside last year's runs saved; the league's mean on the scale.

Two limits known now. The mean check asks 15 of the busiest pitchers to average 100. A model that measures real quality may
rightly put them above it. That still counts as a fail here. And 42 arsenals give a correlation a standard error of about
0.15, so before the holdout is read, 2023 is used to work out how often a model as good as the chosen one would pass the
floor: 2,000 draws of 15 busy pitchers.
