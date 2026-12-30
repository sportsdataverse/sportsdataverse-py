<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [PWHL prediction-spine (T5.3/T5.3b) oracle corpus](#pwhl-prediction-spine-t53t53b-oracle-corpus)
  - [Held-out design (why these files split the way they do)](#held-out-design-why-these-files-split-the-way-they-do)
  - [`shots_train_2024_2025.parquet`](#shots_train_2024_2025parquet)
  - [`game_rates_heldout_2026.parquet`](#game_rates_heldout_2026parquet)
  - [`backtest_heldout_2026.parquet`](#backtest_heldout_2026parquet)
  - [`in_game_wp_holdout_plays.parquet`](#in_game_wp_holdout_playsparquet)
  - [`season_levels_2024_2026.parquet`](#season_levels_2024_2026parquet)
  - [`montreal_2024_{schedule,pbp,game_info,skater_box}.parquet`](#montreal_2024_schedulepbpgame_infoskater_boxparquet)
  - [`upcoming_*.parquet`](#upcoming_parquet)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# PWHL prediction-spine (T5.3/T5.3b) oracle corpus

Committed offline validation corpus for
`sportsdataverse.pwhl.pwhl_xg_proxy` (the best-effort, first-of-its-kind
PWHL power-rating + win-probability spine), covering BOTH xG methods: the
T5.3b **coordinate distance/angle logistic** (`fit_pwhl_coord_xg`, the
default -- geometry from
`sportsdataverse.hockeytech._analytics.add_shot_distance_angle`) and the
original T5.3 categorical `shot_quality` -> empirical-goal-rate proxy
(`fit_shot_quality_xg`). Consumed by
`tests/pwhl/test_pwhl_xg_proxy_oracle.py`. No network access required to run
the oracle suite once these files exist.

Regenerate: `uv run python tools/models/pwhl_prediction/build_pwhl_xg_fixture.py`.

## Held-out design (why these files split the way they do)

The gate is an **out-of-sample** backtest. An earlier cut leaked two ways
(fixed in review): `margin_sd` was grid-searched in-sample on the same games
it scored (making the beats-naive gate non-falsifiable, since
`Phi(exp_margin/margin_sd) -> 0.5 = naive` as `margin_sd` grows), and the
shot-quality tier weights were pooled across all 3 seasons and reused inside
every season's as-of walk. The de-leaked split:

- **the xG model** (tier weights for `quality`, the coordinate logistic for
  `coords`) is fit on **strictly-prior complete seasons** — 2024 for the
  2025 (margin_sd-fitting) walk, 2024+2025 for the held-out 2026 walk — so
  no game is scored by a model fit on its own or later data. (This is a
  leak-free *subset* of what shipped `pwhl_ratings_from_proxy(as_of_date=)`
  uses; production additionally folds in intra-season pre-cutoff shots.)
- **`margin_sd`** is fit **per method** on the **2025 season only** (78
  as-of games; quality 1.21, coords 1.19 — a different xG scale changes the
  exp_margin scale), with the held-out **2026 season kept entirely out of
  the fit**.

## `shots_train_2024_2025.parquet`

- **Source:** `load_pwhl_pbp` seasons 2024 + 2025 (the training pool — the
  seasons strictly prior to the held-out 2026), narrowed to `season`,
  `game_id`, `event`, `shot_quality`, `goal`, **`x_coord`, `y_coord`** (the
  coordinate columns added in the T5.3b rebuild; rink-feet frame, nets at
  `|x| = 89` — coordinate frames documented in the HockeyTech design spec,
  `docs/superpowers/specs/2026-06-09-hockeytech-multi-league-scraper-analytics-design.md`).
- **Capture date:** 2026-07-12 (T5.3b dual-method rebuild). **Row count:**
  22,976 pbp events; 10,593 coord-complete `event == "shot"` rows.
- Fitting `fit_shot_quality_xg` on this pool gives the held-out 2026 walk's
  weights: `quality=0.1201`, `non_quality=0.0501`, `fallback=0.0835`.
- Fitting `fit_pwhl_coord_xg` on this pool gives the held-out 2026 walk's
  coordinate model: fit N 10,593, goal rate 0.0835, in-sample AUC **0.6745**,
  in-sample logloss **0.2733** vs base-rate 0.2871, fitted curve at 4/30/64
  ft straight-on = **[0.2482, 0.1152, 0.0372]** (monotone in distance;
  point-blank ~6.7x long-range). These observed values set the `COORD_*`
  gate floors in the oracle test.
- **Provenance note on `shot_quality`:** two of its four raw values
  (`"Quality goal"` / `"Non quality goal"`) ARE goals by construction (the
  categorical label encodes outcome for made shots), so the fitted weight is
  a genuine empirical goal-rate over each 2-tier quality bucket, not an
  independent predictive signal — see `pwhl_xg_proxy`'s module docstring.

## `game_rates_heldout_2026.parquet`

- **Source:** `pwhl_xg_proxy.pwhl_team_game_xg_rates` on the held-out 2026
  season, scored by the 2024+2025-fit **coordinate** model (the default
  `xg_method="coords"` since the T5.3b rebuild).
- **Dates** come from `load_pwhl_game_info`'s `game_date_iso` (ISO
  timestamp), NOT `load_pwhl_schedules`'s `game_date` (a year-less
  `"Wed, May 8"` string with no reliable chronological parse).
- **Even-strength filter:** `power_play != 1` (nulls kept). The loader's
  `power_play` tags are already the producer-side PP-window back-fill (same
  logic as `sportsdataverse.hockeytech._analytics.backfill_power_play`);
  null means "not inside a derived PP window". Re-running the Python
  back-fill per game re-derives them nearly identically (2025: 938 producer
  PP tags vs 921 re-derived on 5,671 shot rows), so the producer tags are
  used as-is.
- **Row count:** 240 (2026 regular-season games, both home+away rows).

## `backtest_heldout_2026.parquet`

- **Source:** the held-out 2026 as-of-date walk-forward, built by
  `tools/models/pwhl_prediction/build_pwhl_xg_fixture.py`, run for BOTH methods over
  the identical walk: for each 2026 game-date beyond a 10-date burn-in,
  `adjust_rate_opponent` (the SAME function the NHL spine uses)
  opponent-adjusts + shrinks the as-of-date-filtered `game_rates`,
  `nhl_market.expected_goals` scores the day's games, and
  `home_win_prob = Phi(exp_margin / margin_sd)` uses each method's own
  **2025-fit** `margin_sd` (quality 1.21; coords 1.19 — the coords value is
  now `LEAGUE_CONSTANTS["pwhl"].margin_sd` since coords is the default).
- **Columns:** the quality method keeps the legacy names (`exp_margin`,
  `home_win_prob`); the coordinate method adds `exp_margin_coords`,
  `home_win_prob_coords` (joined on `game_id` with an asserted 1:1 match and
  `game_id` dtype equality).
- **Row count:** 107 evaluated games (identical game set for both methods).
- **Honest held-out result (2026, 2026-07-12 rebuild):**
  - naive Brier (p=0.5) = 0.2500
  - quality Brier = 0.2449 (delta **−0.0051**, SE ≈ 0.0053)
  - coords Brier = **0.2444** (delta **−0.0056**, SE ≈ 0.0055)
  - paired coords-minus-quality per-game Brier diff = **−0.0005**
    (paired SE ≈ 0.0006, n=107) — coords is better on the identical games,
    but within noise.
  - calibration (adequately-sampled buckets, n ≥ 30): quality mean_pred
    0.5505 vs mean_actual 0.5607 (dev ~0.0102); coords 0.5492 vs 0.5437
    (dev ~0.0055, n=103 bucket).
  - **Default decision (the oracle rule):** coords gates better held-out on
    every measured axis AND carries real shot-level signal (AUC 0.6745 vs
    the 0.0835 base rate) with no outcome-tautology in its features, so
    **`xg_method="coords"` is the default**. The quality proxy path is kept
    working unchanged for API stability.
  - **Gate (see the test):** held-out CALIBRATION + no-worse-than-naive
    within noise, for BOTH methods. The beats-naive *magnitude* assertion
    remains deliberately absent — neither method's edge reaches 2 SE, exactly
    as expected for a first-of-its-kind scaffold on ~2 prior seasons of a
    6-team league with a strong shrinkage prior. A powered magnitude gate
    needs more PWHL seasons; never add a gate that cannot fail.

## `in_game_wp_holdout_plays.parquet`

- **Source:** the `pwhl_pbp`, `pwhl_schedules` and `pwhl_game_info` release files read on 2026-12-26, through
  `tools/models/pwhl_prediction/train_pwhl_in_game_wp.py --holdout`.
- **Rows:** 28,458 plays of 162 games (2025-26, and 2026-27 to December 23, 2026, playoffs included). Goal rows that
  repeat a scoring shot and finished plays are left out.
- **Columns:** the output of `pwhl_game_state`, `season`, `home_win` (a shootout win counts) and `pregame` (the as-of
  rating's home win probability; 0.550, home ice alone, in a season's first 10 dates).
- `tests/pwhl/test_pwhl_in_game_wp.py` scores it again with the shipped function. `game_id` is `Int64` here.

The other frames carry `Utf8` `game_id` (cast from the raw Int64/Int32, never a
float) and `team`/`opp_team`/`home_team`/`away_team` as the schedule's clean
city names (NOT pbp's own `"PWHL "`-prefixed names) per the ID/join-key
discipline in `CLAUDE.md`.

## `season_levels_2024_2026.parquet`

- **Source:** `tools/fit_pwhl_pregame_levels.py`, which writes it: `load_pwhl_schedules` and `load_pwhl_pbp` for
  2023-24, 2024-25 and 2025-26, read 2026-12-27.
- **Rows:** the 282 finished regular-season games (72, 90, 120). `total_goals` is the schedule's final score, where a
  shootout counts one goal; `ev_xg` is both teams' even-strength xG under the season's own fitted model.
- Its season means average to `avg_xgf` and `avg_total_goals` in `LEAGUE_CONSTANTS["pwhl"]`
  (`tests/pwhl/test_pwhl_pregame_levels.py`).

## `montreal_2024_{schedule,pbp,game_info,skater_box}.parquet`

- **Source:** `load_pwhl_schedules`, `load_pwhl_pbp`, `load_pwhl_game_info` and `load_pwhl_skater_boxscores` for
  2023-24, read 2026-12-27, cut to Montréal's first four games (3, 6, 9 and 11) and to the columns that hold a value.
- The 2023-24 schedule is the only one that writes the team's name without its accent.

## `upcoming_*.parquet`

Inputs and expected rows for `pwhl_upcoming_predictions`
(`tests/pwhl/test_pwhl_upcoming_predictions.py`). Captured 2026-12-30 04:45-04:57 UTC, when 36 of the 180
regular-season games of 2026-27 were final.

- **`upcoming_schedules.parquet`** (313 rows): `pwhl_schedule` for feed seasons 8 and 9 (2025-26 regular season and
  playoffs, 133 games) and 11 (2026-27 regular season, 180 games), without the scores. `season` is added.
- **`upcoming_ratings.parquet`** (24 rows): `pwhl_team_ratings(season, as_of_date=...)` at three cutoffs, named in the
  added `as_of_date` column: 2025-11-22 (4 of 8 teams had played), 2026-01-28 and 2026-12-29.
- **`upcoming_published.parquet`** (163 rows): the 2026 and 2027 files of the `pwhl_game_predictions` release, whole.
- **`upcoming_team_names.parquet`** (20 rows): one row per season and home team from `load_pwhl_schedules([2026, 2027])`,
  whose short names ("Boston") the ratings use.
- **`upcoming_called_off.parquet`** (8 rows): seven postponed games and one suspended game from the USHL and BCHL
  schedules, read by the same parser. No PWHL game on the feed has been called off.
