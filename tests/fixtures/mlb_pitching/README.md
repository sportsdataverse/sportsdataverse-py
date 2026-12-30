<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MLB pitching-spine (T6.1) real-capture fixtures](#mlb-pitching-spine-t61-real-capture-fixtures)
  - [`pitches_2024-06-15.parquet`](#pitches_2024-06-15parquet)
  - [`savant_pitch_arsenal_stats_2024.parquet`](#savant_pitch_arsenal_stats_2024parquet)
  - [`savant_expected_stats_2024.parquet`](#savant_expected_stats_2024parquet)
  - [`pitcher_season_pitches_2023_sample.parquet`](#pitcher_season_pitches_2023_sampleparquet)
  - [`pitcher_holdout_season_2024.parquet`](#pitcher_holdout_season_2024parquet)
  - [`era_siera/pitcher_seasons.parquet` and `era_siera/league_seasons.parquet`](#era_sierapitcher_seasonsparquet-and-era_sieraleague_seasonsparquet)
  - [Deferred (not captured): `stuff_plus_leaderboard_sample_2024.parquet`](#deferred-not-captured-stuff_plus_leaderboard_sample_2024parquet)
  - [Signed ranks by pitch type, 2025 and 2026](#signed-ranks-by-pitch-type-2025-and-2026)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# MLB pitching-spine (T6.1) real-capture fixtures

All fixtures below are **real Baseball Savant captures** (via the shipped `mlb_statcast_*`
wrappers), captured **2026-07-10**, ids pinned `Int64` at capture time. No synthetic data.

## `pitches_2024-06-15.parquet`

- Source: `mlb_statcast_search("2024-06-15", "2024-06-15", player_type="pitcher")`
- Rows: 4,145 (one full day of MLB pitcher-perspective pitches).
- Columns: raw Savant search columns (snake_cased), including `pitcher`, `batter`, `game_pk`,
  `game_date`, `pitch_type`, `release_speed`, `release_spin_rate`, `pfx_x`, `pfx_z`,
  `release_pos_x`, `release_pos_z`, `release_extension`, `plate_x`, `plate_z`, `sz_top`, `sz_bot`,
  `balls`, `strikes`, `stand`, `p_throws`, `description`, `events`,
  `estimated_woba_using_speedangle`, `delta_run_exp`, `at_bat_number`, `pitch_number`, `inning`.

## `savant_pitch_arsenal_stats_2024.parquet`

- Source: `mlb_statcast_leaderboard_pitch_arsenal_stats(year=2024)`.
- Rows: 534 (pitcher x pitch-type rows, full 2024 season).
- Savant ships the pitcher id as `player_id`; **renamed to `pitcher`** (Int64) at capture time so
  every oracle join in this spine uses one consistent key name. Retains Savant's native
  `run_value` / `run_value_per_100` / `pitch_type` columns — the run-value oracle for Stuff+ (①).

## `savant_expected_stats_2024.parquet`

- Source: `mlb_statcast_leaderboard_expected_stats(type="pitcher", year=2024)`.
  **`type="pitcher"` is required** — the default (`type=None`) returns the *batter*
  expected-stats shape, which has no ERA/xERA columns at all.
- Rows: 366 (qualified pitcher-seasons, 2024).
- Renamed at capture time: Savant's `player_id` -> `pitcher`, `xera` -> `x_era`,
  `est_woba` -> `x_woba`. Retains `era` verbatim — the xERA oracle for model ③.

## `pitcher_season_pitches_2023_sample.parquet`

- Source: `mlb_statcast_search("2023-03-30", "2023-10-01", player_type="pitcher",
  pitchers_lookup=[<5 real ids>])`.
- Pitcher ids were **discovered from a live one-week probe** (2023-06-01..06-07, top-5 by pitch
  count), not hand-guessed — verified via `statsapi.mlb.com/api/v1/people/{id}` to be real MLBAM
  ids: Kevin Gausman (592332), Jack Flaherty (656427), Charlie Morton (450203), Max Scherzer
  (453286), Corbin Burnes (669203).
- Rows: 14,120 pitches across the full 2023 season for those 5 pitchers.
- Used by Phase 4 (SIERA-like OLS fit input via a season-prior pull), Phase 5 (TTO/fatigue fit),
  and Phase 8 (injury-risk trailing-window features + leakage tests).

## `pitcher_holdout_season_2024.parquet`

- Source: `mlb_statcast_search("2024-03-28", "2024-10-01", player_type="pitcher",
  pitchers_lookup=[<15 real ids>])`.
- Pitcher ids discovered from a live one-week probe (2024-08-01..08-07, top-by-volume),
  **explicitly excluded against the Stuff+/Command+ training corpus's 30 pitcher ids**
  (2023-06-01..06-07 probe) — a genuine out-of-training population, not merely a different date
  range. See `tools/models/mlb_pitching/capture_holdout.py` (gitignored) for the exact exclusion set.
- Rows: 38,874 pitches, full 2024 season, 15 held-out pitchers.
- **Why it exists**: the single-day (`pitches_2024-06-15`) and 2023-season-sample fixtures were
  each too small/overlapping for a stable oracle check — the day fixture has only a handful of
  pitches per pitcher-arsenal (noisy within-pitcher standardization), and the 2023 sample's 5
  pitchers are a subset of the Stuff+/Command+ training corpus (not a fair generalization test).
  This fixture is the primary oracle-gate population for Phases 2-4 (Stuff+, Command+, xERA).
  It is also the source of `STUFF_LEAGUE_MEAN_RV`/`STUFF_LEAGUE_SD_RV`'s "+"-scale centering
  (see `mlb_pitching_constants.py` and `tools/models/mlb_pitching/recalibrate_stuff_plus.py` — centering on
  the training corpus's own, workhorse-selection-biased mean shifted this population's average
  `stuff_plus` to ~97.6, outside the ±0.5 target; centering on this broader out-of-training
  population is the more defensible choice for a "league average" reference).

For the **2015–2024 private candidates**, these same 15 pitchers are part
of training. Run
`python -m tools.models.mlb_pitching.centering DOWNLOADS CANDIDATES OUTPUT.csv`
to reproduce `centering_2024.csv` from the registered 2024 training release.
The tool verifies the ordered inputs and matches the oracle events and
predictors. It does not use subsequent seasons. Candidate SHA-256 digests:

- Stuff+ `dc820f6cdca4d98937bbb75e905ed9e471b8a5eafa6d50c78137a3186733a65b`
- Command+ `aa97eb8ca41b07b6ba53c25e6b9dece328d76f73e63d2e90a88ff98de7ce2895`

The season mean is weighted by eligible pitches. Reweight full-season
pitch-type means using the sample counts to measure the mix shift.
The residual measures differences within types.

| Candidate | Season mean | Mix shift | Within types | Sample mean |
|---|---:|---:|---:|---:|
| Stuff+ | 100.745 | −0.487 | +0.498 | 100.756 |
| Command+ | 100.353 | −0.048 | +0.427 | 100.731 |

Stuff+ misses even on the full season. For Command+, differences within
pitch types push the sample outside the ±0.5 band. Both sample checks
still fail. Do not use these shifts to recenter the models on the
sample or replace independent forward evaluation.

## `era_siera/pitcher_seasons.parquet` and `era_siera/league_seasons.parquet`

- Source: `python -m tools.models.mlb_pitching.fit_era_siera collect`, 2026-12-27, regular seasons 2015-2026.
- `pitcher_seasons` (9,836 rows): batters faced, strikeouts, walks, batted balls and ground balls from the
  `load_mlb_statcast` releases, and outs, earned runs and batters faced (`retro_bf`) from
  `load_mlb_retrosheet_pitching`, joined on the MLB id through the Chadwick register. No pitcher is missing on
  either side, and the 2024 ERAs equal Savant's (`savant_expected_stats_2024.parquet`, 366 pitchers, two decimals)
  to within 0.006.
- `league_seasons` (12 rows): league wOBA and expected wOBA, and the runs a plate appearance gains per 1.000 of wOBA.
- The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
  may contact Retrosheet at "www.retrosheet.org".

## Deferred (not captured): `stuff_plus_leaderboard_sample_2024.parquet`

The plan called for a small hand-entered sample from a **public published Stuff+ leaderboard**
(FanGraphs / PitchingBot) to rank-correlate against as a third Stuff+ oracle leg. FanGraphs'
pitch-modeling leaderboard is Cloudflare-challenge-gated and JS-rendered (confirmed via `curl` ->
`Just a moment...` challenge page, and via `WebFetch` -> "No data is available" on the rendered
shell); no other public source surfaced verifiable real Stuff+ numbers in plain text within this
session. Rather than fabricate a "published leaderboard sample" (which would violate the repo's
"validate against real captures, never synthetic" rule under a misleading label), **this fixture
and the corresponding third oracle leg (Task 2.4 §b, Spearman vs published rank) are deferred**.
The oracle tests in `tests/mlb/` compare with the published rate as it stands and are strict
expected failures for both bundled models (issue #1894). The command-line form of the gate is
`python -m tools.models.mlb_pitching.pitcher_reference`. It exits 1 for the
current incumbents. Both miss their unchanged signed floors on the 42 joined
2024 fixture arsenals. Separate checks establish the sign with a real walk,
strikeout and homer and compare published relief against batting value.

The 2025 and 2026 Savant arsenal tables were retrieved on December 24, 2026
from `https://baseballsavant.mlb.com/leaderboard/pitch-arsenal-stats?year=YEAR&csv=true`.
Keep player_id (renamed pitcher), pitch_type, pitches and run_value_per_100.
The 507 and 522 reference rows respectively join 495 and 514 eligible
regular-season arsenals. The two `incumbent_arsenals_YEAR.parquet` projections
record counts, mean batting value per 100 pitches and the means of the two
public pitch-level scores for groups with at least ten pitches. Recompute
them with `--downloads DIRECTORY` pointing at the digest-pinned Statcast files
from `tools/models/mlb_pitching/partition.json`. The reference CSV and season
releases are separate captures. Their coverage and exact rates can differ.

| Season | Batting value vs Savant | Stuff+ vs Savant | Command+ vs Savant |
|---|---:|---:|---:|
| 2024 fixture | −0.9993 | −0.2211 | −0.0602 |
| 2025 | −0.9858 | 0.0267 | 0.0722 |
| 2026 | −0.9837 | 0.0344 | 0.1707 |

The held-out seasons clear the 0.04 Command+ floor and miss the 0.20 Stuff+
floor. Recalibration cannot change these ranks. Leave the weights in place
while both signed rank failures and calibration are reviewed.

The denominator check compares Savant pitches, regular-season event counts
and eligible model pitches for each pitcher and pitch type. Equal totals do
not establish equal event identities. Keep all matched arsenals in the gate.

| Stuff+ on equal counts | Arsenals | Savant rank correlation | Event prevention rank correlation |
|---|---:|---:|---:|
| 2024 fixture | 28 | −0.3665 | −0.3623 |
| 2025 | 384 | 0.0492 | 0.0555 |
| 2026 | 348 | 0.0081 | 0.0300 |

The largest 2024 gaps both involve curveballs with all three counts equal.
Pitcher 607625 had 503 pitches and ranked 37th on Stuff+ against third on
both references. Pitcher 605483 had 462 pitches and ranked 41st on Command+
against first on both. Removing count differences leaves both 2024 rank
failures and both later Stuff+ failures in place.

Run `python -m tools.models.mlb_pitching.component_audit` to recompute
the largest gaps across all 42 matched arsenals. For each pitch, convert
the shipped tree contributions from batting run value to pitcher Plus
points and check that the sum with the bias reproduces the public score.
For 607625, horizontal movement (−2.53) and spin (−1.88) reduced Stuff+
to 97.93 on average. For 605483, horizontal location (−3.18), throwing
hand (−2.59) and vertical location (−2.17) outweighed positive Command+
contributions including distance from center (+3.14). The mean was 98.15.

Resampling games 2,000 times gave 95% intervals of 96.78–99.08 (33 games)
and 97.14–99.02 (20 games) respectively. These describe mean scores for
the selected cases. They cannot establish causal effects or quantify
out-of-sample rank uncertainty. Keep the full signed rank checks and
require an untouched season before considering changes.

## Signed ranks by pitch type, 2025 and 2026

Run `python -m tools.models.mlb_pitching.type_ranks DOWNLOADS CANDIDATES`
with the pinned Statcast files and the replay boosters described in
`tools/models/mlb_pitching/refit.md`. The full review still covers
495 and 514 arsenals. Requiring equal Savant, regular-season Statcast
and scored pitch counts leaves 384 and 347 for Stuff+ and 486 and 477
for Command+. Equal counts cannot establish identical pitch identities.

The table shows the change in signed Spearman correlation from the shipped
model to the replay candidate for sinkers. Positive favors the pitcher
on both scales. Savant is fixed. The second target reverses the batting
sign on the pitches in each draw. Both models share each of 2,000
whole-game resamples within a pitch type. Intervals describe these
observed pitchers conditional on selection. They exclude uncertainty
about pitcher selection and any refit.

| Model | Season | Pitchers | Fixed Savant change (95%) | Resampled event change (95%) |
| --- | ---: | ---: | --- | --- |
| Stuff+ | 2025 | 66 | +0.128 [0.072, 0.212] | +0.131 [−0.127, 0.282] |
| Stuff+ | 2026 | 62 | +0.193 [0.121, 0.253] | +0.152 [−0.068, 0.335] |
| Command+ | 2025 | 81 | +0.017 [−0.038, 0.092] | +0.018 [−0.096, 0.140] |
| Command+ | 2026 | 95 | +0.072 [0.010, 0.119] | +0.061 [−0.039, 0.169] |

The command reports every type, withholding ranks below three pitchers or
when a draw loses any pitcher. This occurred in two 2025 Stuff+ four-seam
draws. Every sinker interval using resampled outcomes crosses zero.

Across **all** eligible pitches the 2025–26 Stuff+ candidate mean increased
0.0908 points. The pitch mix contributed −0.0639, movement within shared
types +0.1546, and types entering or leaving the sample +0.0002. Command+
fell 0.7972 points, of which −0.7939 came from within-type movement. The
decomposition averages both seasons' weights for shared types and measures
entry and exit relative to 100. The original gates still fail. Both
seasons have already been examined, so an untouched season is still needed.

`forward/replay/stuff_splitters_2026.parquet` contains the first eight
2026 Savant splitter pitchers ordered by ID. From the verified ordered
holdout scored with the replay Stuff+ pair, retain their event keys,
pitcher and type, the two Plus scores, batting run value and regular-season
source count, then sort by event key. One pitcher has 529 eligible
pitches out of 532, leaving seven across 242 games for the offline test.
