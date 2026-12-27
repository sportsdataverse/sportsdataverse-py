<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [WBB prediction-stack oracle corpus (season 2024)](#wbb-prediction-stack-oracle-corpus-season-2024)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# WBB prediction-stack oracle corpus (season 2024)

Women's mirror of [`tests/fixtures/mbb_prediction/`](../mbb_prediction/README.md)
(same capture script with `PRED_LEAGUE=womens`, same column contracts, same
`Utf8` id convention). Captured **2026-07-07** for the **2024** season
(2023-24 women's Division I). Regenerate with
`PRED_LEAGUE=womens uv run python dev/mbb_prediction/capture_oracle.py <target>`.

| File | Rows | Notes |
|---|---:|---|
| `results_2024.parquet` | 5908 | `load_wbb_schedule([2024])`, completed games.  `status_period` and `format_regulation_periods` joined on 2026-12-16 (overtime count). |
| `team_box_2024.parquet` | 11796 | `load_wbb_team_boxscore([2024])` possession inputs. |
| `results_2007.parquet` | 5239 | `load_wbb_schedule([2007])` through `_normalize_schedule` (ESPN release, read 2026-12-11): `game_id, season, date, home_team_id, away_team_id, home_score, away_score, neutral_site`. Pace-prior WP test (NM-0217). |
| `team_box_2007.parquet` | 928 | `load_wbb_team_boxscore([2007])` (read 2026-12-11): the possession inputs plus `turnovers, total_turnovers, team_turnovers`, all 0 on every row (ESPN's pre-2009 women's box), so `raw_game_efficiency` refuses the season. |
| `pbp_sample_2007.parquet` | 6993 | `load_wbb_pbp([2007])` (read 2026-12-11): every row with `game_play_number % 20 == 1` of all 469 games, the columns the season WP reads plus `text`. |
| `torvik_2024.parquet` | 348 | Women's barttorvik `https://barttorvik.com/ncaaw/2024_team_results.csv`; 348/360 matched (same 12 naming irregularities as the men's capture). |
| `espn_bpi_2024.parquet` | 360 | `espn_wbb_season_powerindex(2024, team_id=...)` per team. |
| `espn_predictor_sample.parquet` | 308 | `espn_wbb_game_predictor`, every 20th completed game (3 of 311 missing predictor data). |
| `espn_odds_sample.parquet` | 175 | `espn_wbb_game_odds` closing lines; women's book coverage is thin (136 of 311 sampled games had no usable book). |
| `pbp_sample_2024.parquet` | 55170 | Every 25th play of all 4,070 eligible games + as-of `pregame_home_prob` + `home_win` label. |
| `ncaa_tourney_2024.parquet` | 134 | Actual 2024 women's tournament (67 games, 68 teams, seeds 1–16 via scoreboard `curatedRank`; headline filter `NCAA Women's Championship`). |
| `turnover_key_team_box.parquet` | 316 | `load_wbb_team_boxscore([2008, 2009, 2010, 2014])`, captured 2026-09-29: both team rows of every 2008 and 2009 Purdue (`2509`) game, every 2010 Stanford (`24`) and UConn (`41`) game, and every 2014 UConn game; raw ESPN `Int32` ids. Cols: `game_id, season, team_id, team_abbreviation, team_score, field_goals_attempted, offensive_rebounds, turnovers, total_turnovers, team_turnovers, free_throws_attempted`. 2009-2010 carry the count in `team_turnovers` with `turnovers`/`total_turnovers` 0 (ESPN `teamTurnovers`; the 2010 final is `300960041`, 10 each); 2009 game `290252509` has 0 under every key; 2008 has 0 under every key in all 22 games; 2014 uses `turnovers`, with a different `team_turnovers`. |
| `turnover_key_schedule.parquet` | 158 | `load_wbb_schedule([2008, 2009, 2010, 2014])`, captured 2026-09-29: those 158 games, raw ESPN columns and dtypes (`game_id, season, date, game_date, home_id, away_id, neutral_site`). Regression slice for the `team_turnovers` fallback and the zero-turnover game drop in `raw_game_efficiency`. |
| `wbb_late_game_2026.parquet` | 218240 | `load_wbb_pbp([2026])` (ESPN `espn_womens_college_basketball_pbp` release, read 2026-12-02): every play of the fourth quarter with `start_game_seconds_remaining <= 120`, plus every overtime play, of all 6,011 holdout games, scores forward-filled per game, with the schedule's `neutral_site`. Holdout late-game gate (tests/mbb/test_mbb_in_game_wp_late_game.py), written by `tools/models/mbb_prediction/train_in_game_wp.py`; 2026 is not a training season. |
| `baseline_in_game_wp/wbb_in_game_wp_eb4207476e.ubj` | -- | `sportsdataverse/mbb/models/wbb_in_game_wp.ubj` at eb4207476e: the pre-2026-11 women's booster (2023-only fit; WP moved away from the leader at 94 final-minute grid steps). The late-game gates must fail on it. |
| `baseline_in_game_wp/wbb_in_game_wp_64b223691e.ubj` | -- | `sportsdataverse/mbb/models/wbb_in_game_wp.ubj` at 64b223691e: the women's booster the possession refit replaced (read `home_has_ball`, never used it) |
| `possession_game_2025_401721636.parquet` | 508 | `load_wbb_pbp([2025])`, game 401721636 (ESPN `espn_womens_college_basketball_pbp` release, read 2026-12-02; a 2025 training-season game with substitution rows), the columns `_home_possession` reads plus `text`. `home_possession` against the next offensive action (tests/mbb/test_mbb_home_possession.py) |
| `wbb_rated_prior_games.parquet` | 11483 | Source: `load_wbb_pbp([2025, 2026])` + `mbb_win_prob._pregame_probs` (ESPN `espn_womens_college_basketball_pbp` / schedule / team-box releases, read 2026-12-02). The college pregame prior gate (tests/mbb/test_mbb_wp_model_cards.py): one row per finished, untied game of 2025 and 2026, `season, game_id, neutral_site, home_team_spread` (null: no college lines), `game_spread_available` (false), `rated_home_prob` (the weekly as-of rating; null for the 1128 games of the season's first days) and `y` (home won). Written by `tools/models/mbb_prediction/wp_model_cards.py evaluate`. |
| `wbb_holdout_gate_sums.parquet` | 287894 | Source: `load_wbb_pbp([2026])` scored through `score_win_prob` (ESPN `espn_womens_college_basketball_pbp` release, read 2026-12-02). The 2026 holdout gate's per-game block totals (tests/mbb/test_mbb_wp_model_cards.py recomputes the gate from them): `game_id, block` (`live`, each period, `ot`, `final_minute`, `bin0`-`bin9`), `n` (live plays), `se` (summed squared error), `sp` / `sy` (summed prediction / outcome), `prior` (`hfa` / `rated`) and `model` (`shipped` / `replaced`, the eb4207476e booster). Written by `tools/models/mbb_prediction/wp_model_cards.py evaluate`. |
| `pregame_projection_schedule_2027.parquet` / `pregame_projection_team_box_2027.parquet` / `pregame_projection_prior_2027.parquet` | 1101 / 2192 / 363 | `load_wbb_schedule([2027])` cut to games dated through 2026-11-20 (played and scheduled), `load_wbb_team_boxscore([2027])` for those games, and `load_preseason_prior(2027, ..., league="womens")`, read 2026-12-02. The women's pregame projection tests in tests/mbb/test_mbb_pregame_projection.py (the `PREGAME_PROB_CALIBRATION` temperature on the real 2026-27 season). Same columns as the men's fixture. Written by `tools/models/mbb_prediction/build_pregame_projection_fixture.py --through 2026-11-20 --league womens`. |
| `preseason_prior_2024.parquet` | 360 | `load_preseason_prior(2024, load_wbb_schedule([2024]), league="womens")` (built from the 2022-23 ESPN schedule and team-box releases, read 2026-12-27) | The prior behind the default anchor of `build_wbb_season_wp(2024)` in tests/wbb/test_wbb_win_prob.py, used with `results_2024` and `team_box_2024`. Cols: `season, team_id, off_dev, def_dev, prior_avg, new_team`. |
| `pregame_calibration_2025.parquet` | 5248 | `mbb_pregame_projections(2025, league="womens")` (sportsdataverse-py ebb2538070b, default prior) joined to `load_wbb_schedule([2025])`: regular season (`season_type` 2), completed, not tied, both sides rated. Cols `game_id, game_date, season, exp_home_margin, home_games, away_games, prior_games, y` (y = home won). Pins the women's `PREGAME_PROB_CALIBRATION` on a real TRAIN season (2025; 2026 was the pre-registered held-out pass and is not copied out): the shipped k must beat k = 1 on log loss and calibration slope. Written by `tools/models/mbb_prediction/fit_pregame_calibration.py fixture --league wbb --season 2025` from the run's build cache (`SDV_PREGAME_CALIB_DIR`, built 2026-12-02 on ebb2538070b, before the constant shipped). |

Observed gate values at capture time (same thresholds as the men's gates;
the spread/total MAE floors are women's observed-floor values — see
`tests/wbb/test_wbb_prediction_backtest.py`): Torvik Spearman 0.9948, Brier
0.1613 vs ESPN 0.1570, spread MAE 3.61 / total MAE 5.56 (n=97), WP decile gap
0.0224 (a retired gate: tests/mbb/test_mbb_wp_model_cards.py replaced it), SoS Spearman 0.9846, seed-order Spearman 0.9756, neutral-site slope
0.9165.
