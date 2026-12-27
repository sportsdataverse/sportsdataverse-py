<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NHL/PWHL prediction-spine oracle corpus (2022-23 / "season 2023")](#nhlpwhl-prediction-spine-oracle-corpus-2022-23--season-2023)
  - [Files](#files)
  - [Deliberately not committed](#deliberately-not-committed)
  - [Known gaps / adaptations (binding: gates set from what's actually observable)](#known-gaps--adaptations-binding-gates-set-from-whats-actually-observable)
  - [Regulation score and goalie saves holdouts (2023-24 .. 2025-26)](#regulation-score-and-goalie-saves-holdouts-2023-24--2025-26)
  - [PWHL oracle gate — DEFERRED (capture contract)](#pwhl-oracle-gate--deferred-capture-contract)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NHL/PWHL prediction-spine oracle corpus (2022-23 / "season 2023")

Captured 2026-07-08 via `tools/models/nhl_prediction/capture_oracle.py`
(`SDV_PY_LIVE_TESTS=1 uv run python tools/models/nhl_prediction/capture_oracle.py`).
Validation season: **2023** (sdv-py / MoneyPuck convention for the 2022-23
NHL regular season). All fixtures are regular-season only (`game_type == "R"`)
to stay comparable with MoneyPuck's `regular` folder.

MoneyPuck data (`moneypuck_teams_2023.parquet`): Data: MoneyPuck.com. Its terms (<https://moneypuck.com/data.htm>) allow non-commercial use with credit; it is kept here only as a test oracle and is not shipped in the wheel or sdist.

## Files

| File | Source | Rows | Notes |
|---|---|---:|---|
| `moneypuck_teams_2023.parquet` | MoneyPuck `teams.csv`, `situation=="5on5"`, `season=2022` (2022-23) | 32 | Per-game normalized (`xgf = xGoalsFor / games_played`, etc). `team: Utf8` abbreviation, matches sdv-py's own NHL abbreviations exactly (`ARI`, not `UTA` -- pre-relocation season). |
| `results_2023.parquet` | `load_nhl_schedules([2023])` for game_id/date/teams; `home_goals`/`away_goals` **the settled score from `load_nhl_pbp_full`'s own GOAL events** (a shootout counts one goal to its winner; relabelled 2026-11-25, 59 shootout games changed, no winner did), not the schedule's score columns (see gap #4 below) | 1312 | `game_id: Utf8`, `date: Date`, `home_team`/`away_team: Utf8`, `home_goals`/`away_goals: Int64`, `neutral_site` hardcoded `False` (not tracked upstream; NHL had no true neutral-site games in 2022-23). |
| `early_season_game_rates.parquet` | `team_game_xg_rates` on the `nhl_pbp_full` and `nhl_schedules` releases, read 2026-12-26 | 876 | Even-strength xG and goals per (game, team): the first 20 game days of 2020-21, when no team left its division, and the first 45 of 2024-25, which New Jersey and Buffalo opened with two games against each other. |
| `espn_power_2023.parquet` | `espn_nhl_season_powerindex_leaders` | **0** | **Confirmed genuinely empty at the ESPN API** -- `count: 0` for every season tried 2021-2026 directly against `sports.core.api.espn.com/.../powerindex/leaders`. ESPN has not populated this endpoint for the NHL league. Dropped as a Phase-1 secondary oracle; the tertiary raw-vs-adjusted-xG sanity check stands in its place. |
| `espn_predictor_sample.parquet` | `espn_nhl_game_predictor` | **0** | **Confirmed permanently unsupported** -- every call returns HTTP 400 `"Predictor is not supported for [hockey/nhl]"`. ESPN does not run a win-probability predictor model for hockey. Task 2.3's win-prob gate is adapted to compare against a documented naive baseline instead of an ESPN-predictor Brier score. |
| `espn_odds_sample.parquet` | `espn_nhl_game_odds`, sampled across 7 dates spanning the season | 20 | `game_id: Utf8` (crosswalked from ESPN's own `event_id` via `(date, home_team, away_team)` after normalizing ESPN's 4 divergent abbreviations: `LA->LAK`, `NJ->NJD`, `SJ->SJS`, `TB->TBL`). `close_puck_line_home`/`close_total` taken from the flat top-level `spread`/`over_under` fields of the first odds-provider row (see gap #5 below); not necessarily identical across games/providers -- documented limitation, not a correctness issue since MAE floors are set from these same observed values. |
| `espn_propbets_sample.parquet` | `espn_nhl_game_propbets` | **0** | **Confirmed 404 for every 2022-23 game tried** (10+ events across multiple dates). Matches the design spec's documented expectation that prop-bet lines are ephemeral and not retained for past games. Task 4.2's propbets-MAE check is skipped when this fixture is empty (documented, not fabricated). |
| `pbp_sample_2023.parquet` | `load_nhl_pbp_full([2023])`, first 5 `game_id`s | 1678 | Full-shape (93-column) real slice for offline unit tests of `nhl_team_ratings`/`nhl_market`/`in_game_features` against the real schema (not synthetic). |
| `ratings_slice_2024_pbp.parquet` | `load_nhl_pbp_full([2024])` (2026-11-30), the rows with a non-null `xg` of the 175 regular-season games from 2023-10-10 to 2023-11-05 | 15186 | `game_id: Int64`, `event_type`, `event_team_abbr`, `home_skaters`, `away_skaters`, `home_goalie_in`, `away_goalie_in`, `xg`: the columns `team_game_xg_rates` reads. `test_nhl_team_ratings_history.py` checks `nhl_team_ratings_history` against per-date `nhl_team_ratings` calls on it. |
| `ratings_slice_2024_schedule.parquet` | `load_nhl_schedules([2024])` (2026-11-30), the same 175 games | 175 | `game_id: Int32`, `season: Int32` (end year), `game_type`, `game_date: Utf8`, `home_team_abbr`, `away_team_abbr`, `home_score`, `away_score`: the columns `nhl_team_ratings` reads. 27 game dates. |
| `team_xg_2023.parquet` | Output of `nhl_team_ratings.team_game_xg_rates` over the full 2023 season pbp (Task 1.1) | 2624 | One row per (game, team); the Phase-1 oracle gate's input. Rebuilt 2026-11-13 on the retrained xG (`nhl_xg_models` 2026-11-13): mean `xgf` 2.10, was 2.84. Rebuilt 2026-12-26 on shot model v2: mean `xgf` 2.06. |
| `in_game_wp_holdout_calibration.parquet` | `tools/models/nhl_prediction/train_in_game_wp.py` (2026-12-11, from the released `nhl_pbp_full`: all 1,398 games of 2024-25 and all 1,394 of 2025-26, playoffs included): every 2025 and 2026 play scored by `nhl_in_game_win_prob` (fit on 2011-2024, gap #6), bucketed into predicted deciles, for the refit and the 2026-11-13 model, with the constant home-ice prior and an as-of prior (a near-holdout: see gap #6) | 210 | `prior, model, slice, bin_mid, mean_pred, mean_actual, n`; `slice` is `all` or a phase (`P1`, `P2`, `P3 to 5:00`, `P3 last 5:00`, `OT/SO`), empty deciles left out. The scalar metrics (Brier, log loss, ECE, calibration intercept/slope, pulled-goalie and late-lead subsets, the game-clustered bootstrap CI against the old model) are in `tools/models/nhl_prediction/in_game_wp_nhl_holdout.json`; `test_nhl_prediction_backtest.py` gates both. |
| `in_game_wp_golden_plays.parquet` | `tools/models/nhl_prediction/train_in_game_wp.py` (written by each fit; this copy by the 2026-12-11 fit, from the released 2026 pbp): two 2025-26 plays from different games for each of 15 states (`GOLDEN_CASES`: regulation leads, the last minute, under the 120 s floor, power plays, pulled goalies, the end of regulation tied and decided, overtime tied and decided, shootout), at pregame home probabilities 0.62 and 0.38 | 30 | `case`, the scorer's pbp state columns, `pregame_home_prob`, `home_win_prob`. `test_nhl_in_game_wp_reproduces_the_golden_holdout_plays` asserts `nhl_in_game_win_prob` returns `home_win_prob` to 1e-12: zeroing any coefficient or the intercept, changing the time floor, or dropping the finished-game rule fails it. |
| `in_game_wp_baseline_2026_11_13.json` | `sportsdataverse/nhl/models/nhl_in_game_wp.json` as shipped 2026-11-13 (6-coef logistic, fit on 2022), copied unchanged | n/a | The baseline `train_in_game_wp.py` scores every fit against (the report's `previous_model`), pinned so a rerun never compares the refit with itself. `test_in_game_wp_report_compared_with_the_pinned_baseline` holds the report to it. |
| `player_props_mae_2024.parquet` | `nhl_player_props(2024)` joined back to realized `load_nhl_skater_boxscores` values for the same player-game (Task 4.2) | 2 | `stat, mae, n` -- MAE(proj_mean, realized) per stat family. Season **2024**, not 2023 (see gap #7 below). |
| `player_props_p_over_calibration_2024.parquet` | Same 2024 backtest, `p_over` bucketed via `calibration_table` against a synthetic fixed line (the stat's own realized median + 0.5) | 19 | `stat, bin_mid, mean_pred, mean_actual, n`. |
| `settled_totals_2024_2026.parquet` | `tools/models/nhl_prediction/fit_pregame.py` (written by each run): every 2023-24 .. 2025-26 regular-season game with pbp, settled score from `load_nhl_pbp_full` GOAL events beside `load_nhl_schedules`' `home_score`/`away_score` (real from 2023-24 on) | 3936 | `game_id: Int64`, `season` (end year), `home_goals`, `away_goals`, `home_score`, `away_score`. The two scores agree in every row. Its per-season mean totals (6.226 / 6.081 / 6.254) average to the `avg_total_goals` seed, which `test_nhl_settled_totals.py` pins. |
| `pbp_shootout_rows_2011_2014.parquet` | `tools/models/nhl_prediction/build_shootout_fixture.py` (2026-12-11, from the released `nhl_pbp_full`): every SHOOTOUT row of a home and an away shootout win per season, 2011-2014, picked from the games whose shootout rows stop being tied (those seasons' pbp adds the winner's shootout goal to the score, sometimes before the shootout is decided); games 2010020008, 2010020015, 2011020003, 2011020020, 2012020010, 2012020020, 2013020009, 2013020011 | 82 | `game_id, season` (text, e.g. `"20102011"`), `event_idx, event_type, period, period_type, game_seconds_remaining, home_score, away_score, home_skaters, away_skaters, home_goalie_in, away_goalie_in`; 43 rows untied. `test_nhl_in_game_wp.py` checks every row scores as tied overtime; fastRhockey's parity fixture carries the same games (its port follows this change). |
| `pbp_goals_settle_2026.parquet` | `load_nhl_pbp_full([2026])`, GOAL events only, of games 2025020001 (regulation, 3-2), 2025020008 (overtime, 4-3) and 2025020006 (shootout with three scoring attempts, 3-4) | 21 | `game_id, event_type, period, period_type, event_team_abbr, home_abbr, away_abbr`. The scores in parentheses are the schedule's; `test_nhl_settled_totals.py` checks `_settled_scores` reproduces them. |
| `starting_goalies_box_2024_2027.parquet` | `load_nhl_goalie_boxscores([2024, 2025, 2026, 2027])` (2026-12-25), 12 of its columns, playoffs included | 19166 | Every dressed goalie of every game to 2026-12-22, unchanged. `test_nhl_starting_goalies.py` scores 2026-27, which the shipped booster was not fitted on |
| `starting_goalies_schedule_2027.parquet` | `load_nhl_schedule([2027])` (2026-12-25), `game_id`, `game_date` and the two teams | 1344 | The whole regular season, so games still to play have a row |

**Replaying the 2026-12-26 pregame fit (#2125)**

Run `python -m tools.models.nhl_prediction.replay_pregame --output DIR` in
a checkout with the locked dependencies. Use a fresh output directory for
each run. The replay is offline. It writes both walks as Parquet (ratings
for each side, expectations and settled outcomes) and the unrounded fits,
Brier objectives, seeds and software versions to `fit.json`. It does not
change the installed constants or regenerate any inputs.

`pregame_inputs.json` records the eight release URLs and SHA-256 digests
captured on 2026-12-27. For each season, `fit_pregame.build_game_rates(year)`
reads the full play feed and schedule. The replay uses these reductions:

- The 2,624 team rows for 2023 matched `team_xg_2023.parquet` exactly.
  `settled_scores_2023.parquet` contains the 1,312 scheduled regular games,
  projected to `game_id`, `home_goals` and `away_goals`. These are the settled
  play-by-play labels, including a single deciding goal in shootouts.
- The manifest's `season_xgf` entries are the unrounded column means of
  `rates["xgf"]` for 2023 through 2026. The 3,936 settled games in 2024
  through 2026 matched `settled_totals_2024_2026.parquet` exactly. The
  season-weighted means were 2.0403994752875145 and 6.1867378048780495.

The first #2125 commit, `ecdedd6440a634425f67c915c45d64823068de9a`, used
the opponent adjustment **before** #2137. The dependency lock was unchanged
through `19cd0973882`. To replay the historical implementation, use a separate
empty directory outside the repository and the same Python environment.
The following shell example isolates the original package while using the
current replay driver. The Python path separator on Windows is `;`.

```sh
repo=$PWD
scratch=$(mktemp -d)
git archive ecdedd6440a634425f67c915c45d64823068de9a sportsdataverse | tar -x -C "$scratch"
(cd "$scratch" && PYTHONPATH="$scratch:$repo" python -m tools.models.nhl_prediction.replay_pregame --output original)
```

On Python 3.13.2, Polars 2.2.0, NumPy 2.5.0 and SciPy 1.18.0, each pass
evaluated the same 1,174 games. The original author's machine and the
historical asset bytes were not independently recorded. The replay uses
the checked-in code and the verified December 27 capture.

| Rating implementation | Pass | HFA | Margin SD | Total scale | Brier |
|---|---:|---:|---:|---:|---:|
| #2125 initial | 1 | 0.029544456 | 0.507674955 | 2.694262910 | 0.23220294226919716 |
| #2125 initial | 2 | 0.029553021 | 0.507696059 | 2.694297494 | 0.232203094832827 |
| After #2137 | 1 | 0.029542595 | 0.507640073 | 2.694659592 | 0.2322024957301152 |
| After #2137 | 2 | 0.029548006 | 0.507603264 | 2.694659592 | 0.2322026661163279 |

Start with HFA 0.0298, margin SD 0.5109, average xGF 2.00 and shrinkage 15.
Round the first two outputs to four places and average xGF to two places
before the second pass. The historical second pass reproduces **all five**
published settings. Starting from the published HFA instead changes which
side of the rounding boundary the optimizer lands on.

The first difference in pass one is already in the adjusted rates for game
`2022020139`, NJD vs CBJ on 2022-10-30. NJD's adjusted offense moves from
2.21762563674923 to 2.2176172866825254 before the optimizer sees the data.
The current two-pass result rounds to 0.0295, 0.5076 and 2.6947. Any
replacement of the published settings requires separate model review.

## Deliberately not committed

- **`pbp_2023.parquet` (full season, ~1.1M rows / 93 cols)** -- re-downloaded
  on demand from the `nhl_pbp_full` sportsdataverse-data release (no gate
  required, not an API call) rather than committed, to keep the repo lean.
  `tools/models/nhl_prediction/build_team_xg_fixture.py` re-downloads it to
  produce the small, committed aggregated fixture above;
  `train_in_game_wp.py` reads every season from a local `--pbp-dir`.

## Known gaps / adaptations (binding: gates set from what's actually observable)

1. **ESPN power-index leaders** and **ESPN game predictor** are genuinely
   unavailable for the NHL league at ESPN's API (confirmed live, not a
   wrapper bug) -- Phase 1's secondary gate and Phase 2's "vs ESPN
   predictor" gate are adapted to use available oracles/baselines instead.
   No gate is silently dropped without a documented reason in the
   corresponding test module.
2. **ESPN propbets** are not retained for past games -- Phase 4's
   propbets-MAE check only runs when a matching line is present (currently
   none), consistent with the design spec's own acknowledged sparsity.
3. **`load_nhl_skater_boxscores` only supports seasons >= 2024** -- the
   2023 skater-boxscore realized-stats backtest for Phase 4 is not possible
   against this fixture corpus; Phase 4's fit/backtest uses **season 2024**
   for skater boxscores (documented in `tools/models/nhl_prediction/fit_props.py` and
   the Phase-4 tests) instead of 2023, while ratings/market (Phases 1-3)
   stay on the 2023 corpus above.
4. **`load_nhl_schedule(s)`'s `home_score`/`away_score` are a placeholder
   constant for every season <= 2023** -- confirmed live: every single
   2022-23 game reports the same "2-3" score, every 2021 game reports "5-2",
   every 2022 game reports "6-3" (season 2024 is correct: 71 distinct score
   combos in a quick sample). This is a real upstream producer bug in the
   `nhl_schedules` sportsdataverse-data release, out of scope to fix from
   sdv-py. **Mitigation (shipped in `nhl_team_ratings.team_game_xg_rates` and
   this capture script):** realized goals are always derived by counting the
   pbp's own `GOAL` events per team, never read from the schedule's score
   columns. The pbp logs every scoring shootout attempt as a `GOAL`
   (`period_type == "SHOOTOUT"`), so the fitting labels use
   `nhl_prediction_constants._settled_scores`, which counts a shootout as one
   goal to its winner (it agrees with the schedule's real 2023-24 .. 2025-26
   scores in all 3936 games). `results_2023.parquet`'s `home_goals`/`away_goals` and
   `nhl_team_ratings`'s `adj_gf`/`adj_ga` both use this pbp-derived source.
5. **ESPN's nested `home_team_odds_close_spread_value` / `close_over_value`
   odds fields are null for every NHL game/provider tried** -- only the flat
   top-level `spread` (confirmed signed relative to the HOME team: negative
   when home is favored, positive when away is favored -- verified against
   `home_team_odds_favorite` across several games) and `over_under` fields
   are populated. `espn_odds_sample.parquet` uses those flat fields; there is
   no verified-"closing" total for NHL (only a "current" value at capture
   time), documented as a limitation on the MAE-vs-total gate.
6. **In-game WP: score x time logistic (2026-12-11 refit).** The 2026-11-13
   model (6 features, a constant score-diff effect, fit on 2022) missed its
   2023 calibration by up to 0.069 per decile because a one-goal lead was
   worth the same with 50 minutes or 50 seconds left. The refit divides the
   score difference by the square root of the regulation time left (plus a
   120 s floor), lets the pregame prior fade with the clock, gives overtime
   its own prior term, and trains on the 2011-2024 development range from the
   released `nhl_pbp_full` (14 seasons, 15,956 games, 4,987,698 plays;
   season-grouped forward folds 2022-2024 picked the form; 2025-2026 held out
   from the fit; the 2026-12-11 form fixes came from scoring it once, so it
   is no longer untouched). Training leaves out finished plays (a side ahead
   with no regulation clock left), which the scorer settles to 1 / 0.
   Holdout Brier 0.1740 against 0.1767 (constant prior) and 0.1701 against
   0.1727 (as-of prior), overall ECE 0.0096 against 0.0117 / 0.0126 against
   0.0159; worst decile 0.0323 / 0.0342; pulled-goalie deviation 0.0103 /
   0.0109 (the 2026-11-13 model: 0.0075 / 0.0094, better on this subset);
   overall level 0.0048 / 0.0057 below the observed home win rate
   (2026-11-13: 0.0012 above / 0.0000): the refit gains on Brier, log loss and ECE
   but gives up some level. The as-of prior run is a
   **near-holdout**: its pbp `xg` comes from the xG model trained on
   2010-2026 and `avg_xgf` was fit on 2022-23 .. 2025-26, so both saw the
   holdout; no holdout outcome enters the constant-prior run (only `hfa`, fit
   on 2022-23), though the coefficients came from training rows whose priors
   used those constants. The report's `holdout_notes` block was added by hand
   on 2026-12-11; this fit's trainer wrote it (`HOLDOUT_NOTES`). The
   overtime prior term reads "no regulation clock left", so a tied end of
   regulation scores as the overtime it goes to (0.5177 at a 0.62 prior, even
   strength, both at 0:00 of the third and at the overtime faceoff; the first
   2026-12-11 fit dropped to a prior-free 0.4919 at 0:00, then jumped back).
   Shootout rows (`period_type == "SHOOTOUT"`) score as tied, even-strength
   overtime: the pbp marks each attempt 1-v-0 with the shooter's goalie out,
   which `in_game_features` no longer reads as a power play or a pulled
   goalie (the first fit's pulled-goalie subset held 2,060 of them). The
   first fit's local pbp files were one season off for 2014-2018 and missed
   2013-14, so it saw 9 seasons; `train_in_game_wp.py` now refuses a
   mislabeled file (owner decision NM-0316, 2026-12-11: refit from the
   release). `tools/models/nhl_prediction/in_game_wp_nhl_partition.parquet`
   lists every game the fit trained on and the holdout scored. A shallow xgboost was rejected
   for the first model because it could not separate a pulled-goalie
   scenario from even strength; the refit stays a logistic for the same
   reason and so the R port can score it exactly.
   A shootout row scores as tied, even with a lead on it: the 2010-2020 pbp adds the winner's
   shootout goal to the score on some shootout rows, sometimes before the shootout is decided
   (3,011 untied rows, 2,439 of them in the 2011-2020 training seasons and 43 in
   `pbp_shootout_rows_2011_2014.parquet`), which read as a lead
   settled the game at 1 / 0 mid-shootout (NM-0328, 2026-12-11). The shipped fit (sportsdataverse-py
   `f24a908be73`) predates the rule: its trainer left out up to 2,439 such rows as finished, and a
   re-run of today's trainer would keep them, tied, so it no longer reproduces that fit exactly.
   The decile gate's bin-size check is 2,000 rows under the constant prior
   (10,000 under the as-of prior): every game starts at 0.523, so the fixed
   0.1-wide bins beside it are thin, and this fit's 0.4-0.5 bin holds 2,039
   rows with a deviation of 0.0323 against the 0.035 floor (owner sign-off,
   NM-0316, 2026-12-11). Every bin keeps the floor.
7. **Player props use season 2024, not 2023.** `load_nhl_skater_boxscores`
   only publishes seasons >= 2024 (season 2024 == the 2023-24 season, per
   sdv-py's convention -- confirmed the source `season` column reports
   `20232024`), so Phase 4's fit (`tools/models/nhl_prediction/fit_props.py`) and
   backtest use 2024 while ratings/market (Phases 1-3) stay on the 2023
   corpus. `nhl_player_props` itself is season-parameterized, so this is a
   validation-corpus choice, not a code limitation.
8. **Player props: Gaussian `p_over` tried and rejected in favor of Poisson.**
   Shots-on-goal and points are non-negative integer counts, not continuous.
   A first pass used `Phi((line-mean)/sd)`; held-out (2024) calibration
   showed it systematically overconfident (worst-bucket deviation ~0.17).
   Switching `_p_over` to a Poisson survival function (`1 - Poisson.cdf(...)`,
   using `proj_mean` as the rate directly) cut the worst deviation to 0.0599
   -- a genuine, verified model fix (not a tuned floor). `proj_sd` in the
   output schema is now `sqrt(proj_mean)` (the Poisson SD) for informational
   consistency, though `p_over` itself no longer uses it.
9. **No propbets-vs-projection MAE check.** ESPN propbets lines are
   confirmed unavailable for every NHL game tried (gap #2 above), so there
   is no real market line to compare `proj_mean` against. `p_over`
   calibration instead uses each stat family's own realized-value median
   (+0.5 to avoid integer ties) as a synthetic fixed line -- documented as a
   substitute, not a fabricated market line.
10. **Player-props matchup/game-script ratings are a single snapshot, not
    per-projected-game as-of.** The per-player USAGE rate in `nhl_player_props`
    IS strictly as-of (an expanding mean over strictly-prior games, leakage-safe
    per row). But the opponent matchup multiplier (model-① `adj_xga`) and the
    game-script tilt (model-② `exp_margin`) read ONE team-ratings snapshot:
    as-of `as_of_date` when given, else **full-season** (the backtest fixture
    path). So `player_props_mae_2024.parquet` / `..._p_over_calibration_2024`
    were built with full-season opponent ratings — a documented second-order
    approximation on the dominant strictly-prior usage term, NOT a
    fully-leakproof forecast. Fully per-projected-game ratings (a per-date
    snapshot recompute) are deferred as too heavy at fixture scale; the public
    `as_of_date` arg tightens the single snapshot but does not make the
    multipliers per-game as-of (its real scope is documented in the
    `nhl_player_props` docstring so it can't be misread as full leakage safety).
11. **Pregame spread gate is a favorite-side agreement check, not a margin MAE.**
    `exp_margin` is positive-when-home-favored; ESPN `close_puck_line_home` is
    negative-when-home-favored, AND an NHL puck line is a near-constant ±1.5
    (the moneyline carries the real favorite). A raw margin MAE would compare
    opposite sign conventions against a near-constant — near-meaningless. The
    gate instead checks whether `sign(exp_margin)` agrees with the market's
    favored side (home favored iff `close_puck_line_home < 0`); observed 10/12,
    floor 0.80. The total-goals MAE (both positive totals) is kept as-is.

## Regulation score and goalie saves holdouts (2023-24 .. 2025-26)

Written 2026-11-25 by `tools/models/nhl_prediction/fit_score_saves.py`, which also fits the
`reg_draw_inflation` and saves constants in `LEAGUE_CONSTANTS["nhl"]`. The saves constants are fitted
on 2023-24, so `goalie_box_2026.parquet` is a true holdout. The shipped `reg_draw_inflation` is fitted on
all four seasons 2022-23 .. 2025-26, so the regulation fixture is scored leave one season out: each
season with the draw inflation and flat outcome rates fitted on the other three (the script prints
both; the test carries them).

| File | Source | Rows | Notes |
|---|---|---:|---|
| `regulation_holdout_2024_2026.parquet` | as-of `nhl_predict_games` over 2023-24, 2024-25 and 2025-26 (`fit_pregame.py`'s walk: ratings strictly before each date, dates[20:] onward, regular season); scores from `load_nhl_pbp_full` GOAL events | 3538 | `game_id: Int64`, `season` (end year), `home_win_prob`, `exp_total`; `reg_home` / `reg_away` count `period_type == "REGULAR"` goals; `final_home` / `final_away` add one goal to the overtime scorer or the shootout winner. The pbp logs every shootout attempt as a GOAL, so the raw GOAL count is not the final score. `test_nhl_regulation_score.py` scores it. |
| `goalie_box_2026.parquet` | `load_nhl_goalie_boxscores([2026])` (2025-26, regular season and playoffs) | 5575 | `game_id`, `game_date`, `team_abbrev`, `home_away`, `player_id`, `starter`, `shots_against`, `saves`; every other column dropped. `test_nhl_goalie_saves.py` projects it with 2025-26 as the only history. |

Gates (set from the observed values; see each test's docstring):

- Each held-out season's leave-one-out 3-way log loss beats independent Poissons and the other
  seasons' flat outcome rates (1.0324 / 1.0401 / 1.0619 against 1.0380 / 1.0442 / 1.0838 and
  1.0598 / 1.0548 / 1.0834).
- Pooled leave-one-out predicted tie probability within 0.02 of the observed rate (0.2285 against
  0.2207). The tie rate itself swings by season (0.240 / 0.208 / 0.206 / 0.249 for 2022-23 ..
  2025-26), so there is no per-season band.
- Pooled paired log-loss gain over independent Poissons above 0.0045 (observed 0.0105 +/- 0.0030;
  per season 0.0057 / 0.0042 / 0.0220, two of them within one standard error on their own).
- Pooled home / away regulation win within 0.035 of observed (0.4028 vs 0.4282, 0.3687 vs 0.3510;
  the home shortfall comes from `home_win_prob`), regulation goal means within 0.15 (3.062 / 2.944
  vs 3.097 / 2.859).
- Saves intervals at 50 / 80 / 90%: implied coverage in `[coverage, coverage + 0.05]` (0.5474 /
  0.8256 / 0.9150), realized within 0.02 of it (0.5461 / 0.8293 / 0.9074), and mean projected saves
  within 0.5 of the mean realized (+0.087). Leave-one-out holds out the draw inflation only; see the
  test module docstring for what stays in-sample.

## PWHL oracle gate — DEFERRED (capture contract)

Per the design spec (Sec 9-7), the PWHL prediction spine ships as
by-reference shims over the NHL core with a women's-league constants row
(`LEAGUE_CONSTANTS["pwhl"]`), but its **oracle gate is explicitly deferred**
— not silently skipped, not faked. Why, and what unblocks it:

- **Blocker (confirmed live at grounding):** `load_pwhl_pbp` carries a
  *categorical* `shot_quality` column (quality tags, not a number), **not**
  the numeric `xg` (Float64) that model ①'s rating engine consumes, and it
  lacks the even-strength state columns the NHL engine filters on
  (`home_skaters`/`away_skaters`/`home_goalie_in`/`away_goalie_in`). So a
  real PWHL AdjXG rating cannot be computed from what sdv-py loads today.
- **What ships now:** the four PWHL modules (`pwhl_prediction_constants`,
  `pwhl_team_ratings`, `pwhl_market`, `pwhl_player_props`) + women's-league
  constants, all wiring-tested (`tests/pwhl/test_pwhl_prediction_shims.py`,
  `test_pwhl_prediction_model_shims.py`): each shim resolves to the right
  NHL core function, defaults `league="pwhl"`, and round-trips a
  correctly-shaped frame. No PWHL constant is fitted/guessed — the seeded
  women's-league row (wider `margin_sd`, stronger `shrink_k`) is a
  documented placeholder awaiting the fit below.
  **Superseded (T5.3/T5.3b)** for `margin_sd` + the shot-quality-proxy /
  coordinate-xG prediction gate — see `tests/fixtures/pwhl_prediction/README.md`;
  only the NHL-contract (model ①) gate below remains deferred. The live win probability
  has its own held-out gate since 2026-12-26 (`tests/pwhl/test_pwhl_in_game_wp.py`).
- **Capture contract to close the gate (when PWHL xG lands):**
  1. Add a numeric `xg` column + the four even-strength state columns to the
     `pwhl_pbp` release (or a sibling `pwhl_pbp_full`), matching the NHL
     `load_nhl_pbp_full` schema the engine reads.
  2. Capture a PWHL oracle corpus in a Task-0.1-style addendum
     (`tests/fixtures/pwhl_prediction/`): a public women's-hockey xG oracle
     (or raw team xG as the concurrent check), a `results_<season>.parquet`
     with pbp-derived goals, and a `team_xg_<season>.parquet`.
  3. Fit `LEAGUE_CONSTANTS["pwhl"]` (`hfa`/`margin_sd`/`total_scale` via a
     PWHL `fit_pregame.py`; `prop_kappa`/`pos_priors` via `fit_props.py` on
     `load_pwhl_skater_boxscores`) and replace the seeded placeholders.
  4. Re-run the Phase-1/2/4 oracle gates with `league="pwhl"` against the
     PWHL fixtures, floors set from observed values (expected lower than NHL
     for the shorter history — the sport, not a defect).
