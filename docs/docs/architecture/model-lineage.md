---
title: Model lineage
sidebar_label: Model lineage
sidebar_position: 4
description: "Where every bundled model artifact and fitted constant in sportsdataverse-py comes from, and the script that fitted it."
---

# Model lineage

Every bundled model artifact and every fitted constant in sdv-py should name the
script that produced it, and that script should be one a reader can open. This
page records where that holds and where it does not. `tests/test_model_lineage.py`
keeps it honest: every `dev/**.py` or `tools/**.py` path cited from package source
must be tracked by git or be listed under [Known gaps](#known-gaps) below, a gap
that becomes tracked must be removed from the list, and every bundled `.ubj`
booster must have a row in the booster registry.

A script in another repository is cited as `repo` + path + the commit it was read
at. "Byte-identical" means the bundled file's sha256 equals the GitHub release
asset's `digest` (checked 2026-10-22; the CFB column is checked against a pin of the release on
every PR and against the release itself nightly, see [Publishing a CFB model](#publishing-a-cfb-model)).

## Bundled boosters (34)

### CFB (`sportsdataverse/cfb/models/`, 11)

The trainers live in
[`cfbfastR-cfb-data`](https://github.com/sportsdataverse/cfbfastR-cfb-data) under
`python/cfb_model_build/` (read at `14419a885`); that repo's `models/REGISTRY.md`
holds each model's gates, retrain date and cadence. Each booster here ships a
`.card.json` beside it, and the same booster, card and gate record are assets of the
`cfb_model_artifacts` release cfbfastR reads.

| artifact | fitting script | bundled in | release byte-identical |
|---|---|---|---|
| `sportsdataverse/cfb/models/ep_model.ubj` | `model_training/train_ep.py` | the 2026-12-01 retrain (#1448) | yes (`cfb_model_artifacts`, 2026-12-02; `espn_cfb_model_artifacts` `ep.ubj` is the older 2026-06-18 fit) |
| `sportsdataverse/cfb/models/wp_spread.ubj` | `model_training/train_wp.py --variant spread` | the 2026-12-01 retrain (#1448) | yes (`cfb_model_artifacts`, 2026-12-02) |
| `sportsdataverse/cfb/models/wp_naive.ubj` | `model_training/train_wp.py --variant naive` | the 2026-12-01 retrain (#1448) | yes (`cfb_model_artifacts`, 2026-12-02) |
| `sportsdataverse/cfb/models/cfb_cp_model.ubj` | `cpoe/` (`python -m cfb_model_build.cpoe --variant both`, the game-state model) | the 2026-12-01 retrain (#1448) | yes (`cfb_model_artifacts`, 2026-12-02) |
| `sportsdataverse/cfb/models/cfb_cp_model_air_yards.ubj` | `cpoe/` (air-yards variant) | the 2026-12-01 retrain (#1448) | yes (`cfb_model_artifacts`, 2026-12-02) |
| `sportsdataverse/cfb/models/fd_model.ubj` | `model_training/fourth_down/rebuild_gate.py refit-r3` (gate record `fd_model.gate.json`; registration `models/fourth_down/PREREG_fd_refit_r3.md`) | the 2026-12-02 R3 refit (#1463) | yes (`cfb_model_artifacts`, 2026-12-03) |
| `sportsdataverse/cfb/models/fg_model.ubj` | `model_training/train_fg.py` (monotone in distance, `min_child_weight` 5) | the 2026-12-12 refit (#1632) | yes (`cfb_model_artifacts`, 2026-12-12) |
| `sportsdataverse/cfb/models/two_pt_model.ubj` | `model_training/two_pt_gate.py` (gate record `two_pt_model.gate.json`) | the 2026-12-12 refit on every flagged try (#1634) | yes (`cfb_model_artifacts`, 2026-12-12) |
| `sportsdataverse/cfb/models/xpass_model.ubj` | `model_training/train_xpass.py` | the 2026-12-01 retrain (#1448) | yes (`cfb_model_artifacts`, 2026-12-02) |
| `sportsdataverse/cfb/models/qbr_model.ubj` | `model_training/train_qbr.py` (gate record `qbr_model.gate.json`) | the 2026-12-02 refit (#1460) | yes (`cfb_model_artifacts`, 2026-12-03) |
| `sportsdataverse/cfb/models/wp_ot_reach.ubj` | sdv-py `tools/fit_cfb_wp_overtime.py` | refit against the 2026-12-01 WP boosters (#1448); the booster is unchanged since, and the card's overtime roll (spread/10 drive term, `live_bound`) was refit 2026-12-15 with `--overtime-only` (#1675, gate record `tools/validation/reports/cfb_wp_overtime_gate_2026_12_15.md`) | yes (`cfb_model_artifacts`: booster 2026-12-02, the refit card 2026-12-15; fit here, the card pins the sha256 of the boosters it corrects) |

The six boosters of the 2026-12-01 retrain still bundled (EP, both WP variants, xPass and
the game-state CP model trained on 2004-2026 finals reprocessed with sdv-py `9d7bfe0093`; the
air-yards CP model on the 2025-2026 plays that carry air yards) are newer than the
`espn_cfb_model_artifacts` assets of the same name, so the release is not their source; their
cards record the training frame and seasons. `two_pt_model` was refit on 2026-12-12 (#457) on the same
frame: the retrain had learned from the 1,960 rows ESPN's `pointAfterAttempt` labels (48.9% success; the
3,349 offensive-touchdown two-point tries convert 42.9%) and on the margin before the touchdown, which both
libraries do not serve. It now labels every such try from the scoreboard, drops the `era` feature no tree
used, and is gated leave-one-season-out against the base rate and the outgoing booster
(`two_pt_model.gate.json`). The gain is mostly the level: served, the old booster averaged 0.50. A second
2026-12-12 refit (#1634) adds the tries that are not on an offensive touchdown row (99 on their own row, 112
after a return touchdown; 3,560 rows), and that booster is the one bundled and published. On the same
season folds it ties the touchdown-rows-only fit on the touchdown rows the calculator scores (Brier +0.00015,
95% CI -0.00026 to +0.00049). `fg_model` was refit the same day (#1632), constrained so a longer kick is never
likelier to be made and with `min_child_weight` 5 so the long-kick tail sits lower (flat from 61 yards at 0.16-0.31 by era;
the 2026-12-01 fit was flat from 58 at 0.30-0.41; in the current era the new tail reads 0.31 against 0.39
observed past 60 yards, 18 kicks); its card carries the leave-one-season-out check. `fd_model` and `qbr_model` were not part of that
retrain. `fd_model` was refit on 2026-12-02 (R3, #1463) on the rebuilt corpus with the shipped recipe, 2004-2025,
and gated on non-inferiority to the previous booster on the 2026 regular-season holdout (`fd_model.gate.json`). `qbr_model` reads EPA-derived features (`qbr_epa`, `pass_epa`, ...), so it was refit on
2026-12-02 (#1460) on the `adv_passing` rows republished with the new EP model's EPA. Its gate record
(`qbr_model.gate.json`) comes from cfbfastR-cfb-data's R2 pre-registration. That re-gates the same bytes
against the outgoing fit on a fresh holdout, 2026 weeks 5-14, because R1's weeks 1-4 had already been spent
choosing between arms.

### NFL (`sportsdataverse/nfl/models/`, 12)

The trainers live in [`nfl-data`](https://github.com/sportsdataverse/nfl-data)
under `python/model_training/` (read at `98cfb72`); its `models/REGISTRY.md` holds
the gates and cadence. All NFL boosters ship cards. Ten lack a retained local training script and split.

| artifact | fitting script | bundled in | release byte-identical |
|---|---|---|---|
| `sportsdataverse/nfl/models/ep_model.ubj` | `play_level` at nfl-data `bbe7269` (nflfastR's `cal_data` rows and roof mapping, 1999-2025 `nfl_model_pbp`) | this PR | no (refit after the 09-10 release; the `nfl_model_artifacts` copy is the June 2026 fit, from before that refit, and this package does not read it) |
| `sportsdataverse/nfl/models/wp_naive.ubj` | `play_level` | `c61e0d9ad1` | yes |
| `sportsdataverse/nfl/models/wp_spread.ubj` | `play_level` | `c61e0d9ad1` | yes |
| `sportsdataverse/nfl/models/cp_model.ubj` | `play_level` at nfl-data#88 (trained from 2009) | this PR | no (refit after the 09-10 release; `nfl_model_artifacts` is republished with the nfl-data follow-up) |
| `sportsdataverse/nfl/models/xpass_model.ubj` | `decision_models` | `c61e0d9ad1` | yes |
| `sportsdataverse/nfl/models/fg_model.ubj` | `decision_models` (per the nfl-data registry) | `c61e0d9ad1` | unverifiable (no release asset; bundle only) |
| `sportsdataverse/nfl/models/two_pt_model.ubj` | `decision_models` (per the nfl-data registry) | `c61e0d9ad1` | unverifiable (no release asset; bundle only) |
| `sportsdataverse/nfl/models/qbr_model.ubj` | `akeaswaran/cfb_qbr` `qbr_xgb.R` (`ca94e63`, 2021; a CFB-trained model) | `2e52d0625a` (re-saved with feature names, trees unchanged) | n/a (no release) |
| `sportsdataverse/nfl/models/nfl_playcall.ubj` | sdv-py `tools/models/nfl_scheme/train_playcall.py` (`04b729e6d2`) | `04b729e6d2` | n/a (bundle only) |
| `sportsdataverse/nfl/models/play_text_cp_model.ubj` | sdv-py `tools/models/nfl_game_state_completion/train.py` (nflverse plays, 2006-2025; tested on 2026) | this PR | n/a (bundle only) |
| `sportsdataverse/nfl/models/ot_wp_out.ubj` | nflfastR's overtime drive-outcome booster (nflfastR 7.0.0 `R/sysdata.rda` at `fd2334e9`, nflverse/nflfastR #644), exported by sdv-py `tools/models/nfl_ot_wp/export_nflfastr_ot_wp.R`; not refit | `6ae0045e79` | n/a (bundle only; byte-identical to the fd2334e9 export) |
| `sportsdataverse/nfl/models/ot_wp_dur.ubj` | nflfastR's overtime drive-duration booster (same source and export) | `6ae0045e79` | n/a (bundle only; byte-identical to the fd2334e9 export) |

The two fourth-down boosters are not bundled: `ep_wp._MODEL_URLS` downloads them from the `nfl_model_artifacts`
release on first use and caches them under `<cache_dir>/models/nfl_model_artifacts/`. Both were refit in nfl-data
on 2026-12-03 under pre-registered one-look gates (`models/fourth_down/` there), non-inferiority to the boosters
they replace (97.5% upper Brier difference < 0.0005, calibration < 0.005, game-clustered):

| artifact | fitting script | gate | previous booster |
|---|---|---|---|
| `fd_model.ubj` (`a14f3e1e…`) | `decision_models/refit_gate.py run` (R1), nflverse pbp 1999-2021 + 2024-2025 | R1 on 2022-2023: pass, Brier upper +0.000187 | `74020522…` (the 2026-06-24 full-history fit) |
| `wp_model.ubj` (`912dacb9…`) | the same R1 run, nflverse pbp in `cal_data`'s shape | R1 failed (Brier upper 0.000985); R2 on the 179 completed 2026 regular-season games passed, Brier diff -0.00107 (upper -0.00014) | `56444fc0…` (fit on nfl4th's `cal_data.rds`, 1999-2019) |

The previous pair stays on the frozen `nfl_4th_down_models` tag, which older sdv-py versions read.

**The NFL decision models now diverge from upstream nfl4th.** `nflverse/nfl4th` ships its own models, and the
refit pair is not a port of them. Against nfl4th's own published 2022 values (4,239 fourth downs,
`tests/nfl/fixtures/nfl4th_2022_slice.parquet`), measured 2026-12-03:

| column | corr (old pair -> new) | MAE (old -> new) | max \|diff\| (old -> new) |
|---|---|---|---|
| `go_wp` | 0.99863 -> 0.99899 | 0.01216 -> 0.01046 | 0.1060 -> 0.0987 |
| `fg_wp` | 0.99829 -> 0.99868 | 0.01290 -> 0.01146 | 0.1078 -> 0.1101 |
| `punt_wp` | 0.99848 -> 0.99892 | 0.01247 -> 0.01034 | 0.0948 -> 0.0981 |
| `go_boost` (pct-pts) | 0.95876 -> 0.96157 | 0.676 -> 0.716 | 6.50 -> 7.68 |

The new pair is closer to nfl4th on average and further on its worst plays; `go_boost`, a difference of two win
probabilities, moves furthest. The owner re-baselined the oracle floors in `tests/nfl/test_nfl_fourth_down.py` to
these values on 2026-12-03.

### Basketball and baseball (11)

| artifact | fitting script | bundled in |
|---|---|---|
| `sportsdataverse/nba/models/nba_in_game_wp.json` | sdv-py `tools/models/nba_prediction/train_in_game_wp.py --league-id 00` (a five-term logistic, not a booster; train 2013-2023 and 2025, holdout 2026; replaced the booster of #1075 on 2026-12-28; the comparison, with the two checks it missed, is `tools/models/nba_prediction/in_game_wp_design.py` and its json) | #2222 |
| `sportsdataverse/nba/models/wnba_in_game_wp.ubj` | sdv-py `tools/models/nba_prediction/train_in_game_wp.py --league-id 10 --artifact wnba_in_game_wp.ubj` (`2413d0bfb2`) | `2413d0bfb2` |
| `sportsdataverse/nba/models/nba_play_chance.npz` | sdv-py `tools/models/nba_projected_box/train_play_chance.py` (train 2022-2024, holdout 2025 and 2026, scored once; the chance of playing in `nba_projected_box`) | #1994 |
| `sportsdataverse/nba/models/nba_epv.ubj` | sdv-py `tools/models/nba_epv/train_epv.py --league-id 00` (train 2022-2024, holdout 2025, confirmation 2026; 8-second transition window since 2026-11-17; shared rim since 2026-12-07; gates, partition and importance beside it) | #1113, refit #1216, #1594 |
| `sportsdataverse/nba/models/wnba_epv.ubj` | sdv-py `tools/models/nba_epv/train_epv.py --league-id 10` (train 2022-2024, holdout 2025, confirmation 2026; dated as-of scoring level; 8-second transition window since 2026-11-17; shared rim since 2026-12-07; card, gates, partition and importance beside it) | #1120, refit #1216, #1594 |
| `sportsdataverse/mbb/models/mbb_epv.ubj` | sdv-py `tools/models/nba_epv/train_epv.py --league-id mbb` (train 2022-2024, holdout 2025, confirmation 2026; as-of scoring level; shared rim, by the shot chart, since 2026-12-07; gates, partition and importance beside it) | #1118, refit #1594 |
| `sportsdataverse/mbb/models/wbb_epv.ubj` | sdv-py `tools/models/nba_epv/train_epv.py --league-id wbb` (train 2022-2024, holdout 2025, confirmation 2026; as-of scoring level; shared rim, by the shot chart, since 2026-12-07; gates, partition and importance beside it) | #1118, refit #1594 |
| `sportsdataverse/nba/models/nba_shot_make.ubj` | sdv-py `tools/models/nba_shot_value/train_shot_make.py --league-id 00` (train 2023-2025, holdout 2026, monitor 2027; gated walk-forward 2019-2026 against the zone table it replaces as `score_shot_xpoints`'s NBA default, threes on the zone value; report, partition and importance beside it. Three gate-2 misses, 2019, 2021 and 2023, are owner-accepted exceptions (`OWNER_ACCEPTED`, owner ruling 2026-11-25). The WNBA fit failed its gates and ships no booster: `shot_make_wnba_holdout.json`. Cadence: TODO, no workflow runs the fitter; refit after each complete season, moving the train, holdout and walk seasons forward, then refit `TALENT_SHRINKAGE_K["00"]`) | #1311 |
| `sportsdataverse/mbb/models/mbb_in_game_wp.ubj` | sdv-py `tools/models/mbb_prediction/train_in_game_wp.py --league mbb` (train 2022, 2023, 2025; holdout 2026; confirmation 2024; possession input `home_possession` since #1459, design comparison `possession_design.py`; fit before the 2022 clock repair, whose refit was not adopted: `in_game_wp_mbb_clock_refit.json`; the bonus and timeouts left, added together and scored on 2025, did not help, and the bonus alone gained half of what the rule asks for: `foul_timeout_design.py`; travel, altitude and rest, or each host's own home court, added to the pregame number and scored on 2023 to 2026, did not help: `site_design.py`; fit on the weekly as-of prior, and since 2026-12-27 `build_mbb_season_wp` / `build_wbb_season_wp` score it on the prior-blended `rated_home_prob` instead, which lowered live log loss on 2025 and 2026 in both leagues: #1950) | #1104, refit #1459 |
| `sportsdataverse/mbb/models/wbb_in_game_wp.ubj` | sdv-py `tools/models/mbb_prediction/train_in_game_wp.py --league wbb` (same seasons and possession input; neither the bonus and timeouts left nor the site terms helped here) | #1104, refit #1459 |
| `sportsdataverse/mlb/models/mlb_stuff_plus.ubj` | sdv-py `tools/models/mlb_pitching/fit_stuff_plus.py`, names re-attached by `tools/models/mlb_pitching/relabel_boosters.py` (`9c883ae281`) | `9c883ae281` |
| `sportsdataverse/mlb/models/mlb_command_plus.ubj` | sdv-py `tools/models/mlb_pitching/fit_command_plus.py`, names re-attached by `tools/models/mlb_pitching/relabel_boosters.py` (`9c883ae281`) | `9c883ae281` |

The four in-game WP models (the NBA's formula and three boosters) each ship a `.card.json` beside them, built from the fit report, the holdout
scoring and the model file: NBA and WNBA by sdv-py `tools/models/nba_prediction/wp_model_cards.py`
(`tests/nba/test_nba_wp_model_cards.py`), MBB and WBB by `tools/models/mbb_prediction/wp_model_cards.py`
(`tests/mbb/test_mbb_wp_model_cards.py`, which also holds the college holdout gate). Each test fails on a stale
card. The four EPV models and shot-making model also ship cards checked against their retained reports.

The college refit (#1104; possession refit #1459) has a pre-registered confirmation season, 2027 (owner decision, 2026-11-09): once
it is complete, the 2026 holdout gate (the same rule, blocks and fixed replaced booster) is run on it once,
with nothing re-tuned in between. The reason is the gate's power: the overtime block holds only 326 MBB /
257 WBB holdout games, and 52 gate cells (22 MBB, 30 WBB) at a one-sided 2.5% false-failure rate expect
about 1.3 false failures per refit. The gate keeps its absolute-value form (|calibration in the large|
compared paired); the owner chose "as is" over a signed paired difference. Both cards carry it
(`holdout_gate.preregistered_confirmation`), and the card test pins it.

### Hockey (`sportsdataverse/hockeytech/models/`, 1, and `sportsdataverse/nhl/models/nhl_starting_goalie.ubj`)

| artifact | fitting script | bundled in |
|---|---|---|
| `sportsdataverse/hockeytech/models/hockeytech_xg.ubj` | sdv-py `tools/fit_hockeytech_xg.py` (AHL, OHL, QMJHL and ECHL shots on goal; gate: train 2024-25, test 2025-26, better than distance and angle by over two standard errors in every league; the shipped booster is fitted on both seasons) | this repo |
| `sportsdataverse/nhl/models/nhl_starting_goalie.ubj` | sdv-py `tools/models/nhl_prediction/fit_starting_goalies.py` (who starts in goal, from the `nhl_goalie_boxscores` and `nhl_schedules` releases; gate: train 2010-11 to 2023-24, test 2024-25 to December 2026, better than the share of the last ten starts by over two standard errors in log loss and in the likeliest goalie; the shipped booster is fitted through 2025-26) | this repo |

The PWHL live win probability (`sportsdataverse/nhl/models/pwhl_in_game_wp.json`) is the NHL model's file with its
coefficients unchanged. `tools/models/pwhl_prediction/train_pwhl_in_game_wp.py` compares it with refits on the PWHL's
2023-24 and 2024-25 games, and scored it once on the 162 games from 2025-26 to December 23, 2026
(`in_game_wp_pwhl_holdout.json` beside it).

The NHL expected goals boosters are not bundled: `nhl_xg` reads them from the `nhl_xg_models` release.

## Fitted constants

| constant | fitting script | status |
|---|---|---|
| `cfb_adjusted_breakdowns._PUBLISHED` (per breakdown and side: published adjusted or raw, and the display shrinkage `k` in plays) | `tools/fit_cfb_adjusted_breakdowns.py` | tracked. Pre-registered rule, fixed before any number was computed: split-half (odd / even games of the rated team, each half refit) Spearman-Brown reliability on 2014-2023; adjusted if its reliability is at least 0.50 in every season and 0.03 above the raw value's on average, else raw with shrinkage if the raw value's average is at least 0.40, else not published. `k` = pooled noise per play over the halves' covariance, 2014-2023. Input: the cfbfastR-cfb-data team-summaries frame (`prepare_plays_input`). 2024-2025 is a holdout, reported in the constants' comments and never used to re-tier. The fitter's split-half table is committed as `tests/fixtures/cfb_adjusted_breakdowns/split_half_by_season.csv`; `tests/tools/test_fit_cfb_adjusted_breakdowns.py` re-derives every published tier and `k` from it and checks the holdout seasons move none. Refit policy: re-run after each complete season; a tier change ships as its own PR |
| `cfb_special_teams_phase._K_PHASE` (display shrinkage `k` in opportunities per phase: punt 62.7, kickoff 155.4, punt return 216.7, kick return 123.5) and `_FG_KAPPA` (beta-binomial prior strength for FG makes over expected, 99.1 attempts) | `tools/fit_cfb_special_teams_phase.py` | tracked. Fixed before any number was computed: `k` = the split-half (odd / even games of the rated team) pooled noise per opportunity over the halves' covariance of the raw value, 2014-2023; `kappa` by beta-binomial moments over the 2014-2023 kicker-seasons. Input: the released pbp of FBS-vs-FBS games (punt, kickoff and FG rows outside garbage time by the score-margin rule). Gate: per phase, the 2014-2023 mean split-half reliability of the shrunk value at least the raw value's; punts, kickoffs and punt returns pass, kick returns fail (.251 vs .260). Refit 2026-12-25 on the play-by-play published that day (cfbfastR-cfb-data `08c9bf33b`), same rules and verdicts. All four phases are published in the `cfb_special_teams_phase` release (`load_cfb_special_teams_phase`), kick returns labeled as noisier. The kicker value's year-over-year correlation is reported, not gated: .129 on train pairs and .232 on pairs ending in 2024-2025, or .165 / .160 with the season league mean taken out (the level correlation partly tracks that mean). Every attempt counts: one tried before fourth down (6 to 8% of a season), where the play-by-play leaves `fg_make_prob` null, is scored with the same bundled field-goal model. The fitter's per-season tables are committed as `tests/fixtures/cfb_special_teams_phase/halves.parquet` and `fg_kickers.parquet`; `tests/tools/test_fit_cfb_special_teams_phase.py` re-derives every constant and the gate verdicts from them and checks the 2024-2025 holdout moves none. Refit policy: re-run by hand after each complete season (no workflow runs the fitter yet) |
| `nfl_adjusted_breakdowns._PUBLISHED` (per breakdown and side: published raw with the display shrinkage `k` in plays; no NFL breakdown is opponent-adjusted) | `tools/fit_nfl_adjusted_breakdowns.py` | tracked. Refit per league, not seeded from the college values: the `cfb_adjusted_breakdowns` rule imported unchanged from `tools/fit_cfb_adjusted_breakdowns.py` (split-half Spearman-Brown on 2014-2023, adjusted at 0.50 every season plus a 0.03 gain, raw at 0.40, `k` = pooled noise over covariance), applied to NFL regular seasons of `nfl_model_pbp` through `nfl_adjusted_breakdowns`' own mapping. 17 of 40 (breakdown, side) pairs publish, all raw-tier: over 17 games no slice's adjustment clears the adjusted bar. 2024-2025 is a holdout. The fitter's split-half table is committed as `tests/fixtures/nfl_adjusted_breakdowns/split_half_by_season.csv`; `tests/tools/test_fit_nfl_adjusted_breakdowns.py` re-derives every tier and `k` from it, checks the holdout moves none, and rebuilds 2024's rows from the play-by-play fixture so a slice-flag edit that leaves the table stale fails. Refit policy: re-run by hand after each complete season; a tier change ships as its own PR |
| `nfl_special_teams_phase._K_PHASE` (punt 154.1, kickoff 159.3, punt return 211.5, kick return 933.1 opportunities) and `_FG_KAPPA` (116.0 attempts) | `tools/fit_nfl_special_teams_phase.py` | tracked. Refit per league: `tools/fit_cfb_special_teams_phase.py`'s `k`, `kappa`, gate and kicker year-over-year functions imported unchanged, on the punt, kickoff and FG rows of NFL regular seasons of `nfl_model_pbp` 2014-2023 (garbage time by the same score-margin rule). Gate: punts and punt returns pass; kickoffs (.232 vs .239) and kick returns (.010 vs .019) fail, both still published and in the per-game total (the check is reported, not enforced, as in the college board) (kick returns carry almost no team signal, hence the large `k`). The kicker value's year-over-year correlation is reported, not gated: .156 on train pairs, .074 on pairs ending in 2024-2025, or .084 / .187 with the season league mean taken out. `nfl_model_pbp` scores `fg_make_prob` only on fourth down, so an attempt tried on first to third down (the end-of-half and walk-off kicks, 2024: 103 of 1,166) is scored with the same bundled field-goal model, which reproduces the column exactly on every fourth-down attempt; an attempt with no spot or season, or any attempt when the model cannot load (which warns), stays unrated. The fitter's per-season tables are committed as `tests/fixtures/nfl_special_teams_phase/halves.parquet` and `fg_kickers.parquet`; `tests/tools/test_fit_nfl_special_teams_phase.py` re-derives every constant and the gate verdicts and rebuilds 2024's tables from the play-by-play fixture, so a mapping edit that leaves them stale fails. Refit policy: re-run by hand after each complete season |
| `nfl_scheme_constants.ENVIRONMENT_FG_COEF` (field goal make-probability shifts for wind, temperature, altitude and 56+ yard tries), `NEUTRAL_GAME_ALTITUDE` / `STADIUM_ID_ALTITUDE` / `STADIUM_ALTITUDE` and `EB_PRIOR["K_fg"]` (147 attempts) | `tools/models/nfl_scheme/fit_env_fg_coef.py`, `tools/models/nfl_scheme/build_stadium_altitude.py`, `tools/models/nfl_scheme/fit_eb_priors.py` | tracked. Fitted on 2010-2018 kicks (n=9,277) with each stadium's altitude from `load_espn_venues()`; the first fit (2026-07-08) used sea level everywhere but Denver and Glendale. Held-out 2019-2026 kicks (n=8,558): log loss 0.38008 vs 0.38011 (paired -0.00004, SE 0.00020), a tie; worst decile calibration gap 0.029 vs 0.050. Eight neutral games (31 attempts) retain domestic stadium IDs and use the actual venue by nflverse game ID. The altitude slope is 0.061 per 1,000 feet (SE 0.031). |
| `nba_rapm.RAPM_PENALTY` (NBA 2,683, WNBA 1,931) | `tools/fit_rapm_penalty.py` | tracked; `curves` reads the possessions release assets (network), `report` scores offline and writes the pooled CV error that `tests/fixtures/bb_rapm_penalty` commits, from which `tests/tools/test_fit_rapm_penalty.py` re-derives both values and the as-of picks. The G League key `"20"` is **seeded** with the NBA value, not fitted. Refit policy: re-run after each complete season, and change a value only when the pooled pick moves off it by more than one standard error of the per-season differences (it moved once in the NBA history, 2,276 to 2,683 at 2018-19); a change re-scales every season, so it ships with a republish of every season's `player_impact`. Plain RAPM, `nba_player_impact` / `wnba_player_impact` and `{nba,wnba}_player_factor_rapm` fit before November 2026 used RidgeCV's per-season pick instead and are not comparable across seasons. `nba_decay_rapm(asof=...)` fits at the same penalty since December 2026; the held-out comparison with the grid it cross-validated before is `tools/gate_decay_rapm_penalty.py` (clear next-season gain in the NBA, no difference shown in the WNBA) |
| `nba_spm.SPM_ALPHA` (100, the default equal-weight fit) and `SPM_ALPHA_WEIGHTED` (30), `nba_adj_rapm.ADJ_RAPM_PENALTY` (NBA 3,728, WNBA 2,683), `ADJ_RAPM_PRIOR_SCALE` (2, default) and `ADJ_RAPM_PRIOR_SCALE_WEIGHTED` (1.5) | `tools/fit_adj_rapm_penalty.py` | tracked. The defaults are the published configuration (#1150). The `*_WEIGHTED` constants are the minute-weighted alternative (#1309): opt-in through `train_spm(..., weight="min")`, and not shipped, because as the prior it fails the NBA producer's `r_rapm_adj_min` floor (2026-11-26). `spm` fits the prior's own penalty first: the player-grouped CV error of the minute-weighted `train_spm` on each season's own plain RAPM, pooled over 1997-2026 per league; `tests/fixtures/bb_adj_rapm_penalty` commits that curve (`spm_cv.parquet`) and four seasons' training rows, from which `tests/tools/test_fit_adj_rapm_penalty_spm.py` re-derives `SPM_ALPHA_WEIGHTED` (the NBA pick; the WNBA's own pick, 100, is within 0.3% at 30, so the value is shared) and gates the weighting on a next-season split. `curves --prior-rule equal` into a second OUT plus `report --baseline` pair the refit against the equal-weight prior at its #1150 scale 2 season by season (held-out error on the same games, next-season Spearman / R^2); the fixture's `report.json` carries that block, and `test_fit_adj_rapm_penalty.py` gates the per-season spread band and the paired held-out delta from it. `curves` reads the possessions release assets and the -raw stores' leaguegamelog captures (network or local) and chains the SPM prior as the producers do. `report` scores offline and writes the pooled CV error over penalty and prior scale that `tests/fixtures/bb_adj_rapm_penalty` commits, from which `tests/tools/test_fit_adj_rapm_penalty.py` re-derives the penalty at the frozen scale and checks that the scale beats the unscaled prior on held-out games. The scale itself was chosen where next-season R^2 and Spearman peak and held-out error is at or near its minimum, which only `report` measures (its `report.json` `forecast` block); the test does not re-derive that peak. The G League key `"20"` is **seeded** with the NBA values. Refit policy: as `RAPM_PENALTY`'s; a change re-scales every season, so it ships with a republish of every season's `player_impact`. Adjusted RAPM fit before #1150 used RidgeCV's per-season pick at the unscaled prior |
| `nba_box_prior.BOX_PRIOR_PAD_POSS` (1,000), `BOX_PRIOR_HALF_LIFE` (4 seasons), `BOX_PRIOR_RIDGE_ALPHA` (1.0), `BOX_PRIOR_AGE_CENTER` (27), `BOX_PRIOR_LEAVE_SEASON_OUT_THROUGH` (2005), `BOX_PRIOR_FOLDS` (5); `nba_reml_rapm.REML_PENALTY_BOUNDS` (10, 1e7); `tools/fit_box_prior_v2.py` `CHRONO_SHARE` (0.6) | none (chosen a priori, documented at the constants) | **not fitted**: set before the gate ran and not tuned on it. `tools/fit_box_prior_v2.py` fits the box prior itself (per season: walk-forward from 2006, leave-one-season-out through 2005, five player folds; nothing is frozen in the package) and gates `nba_reml_rapm` against `nba_adj_rapm` on held-out games and a chronological split; `tests/fixtures/bb_box_prior_v2` commits its `gate.parquet` / `report.json` and `tests/tools/test_fit_box_prior_v2.py` re-derives the gate and tests the harness's leakage wiring. `nba_reml_rapm` defaults to the fixed `ADJ_RAPM_PENALTY` (owner decision 2026-11-10: it beat the per-call REML pick on held-out games in 27 of 29 seasons); that value was fitted for the previous-season SPM prior, so refitting it for the v2 prior is a follow-up. `penalty="reml"` chooses penalties per call. Cadence: TODO, no workflow runs the fitter yet; publishing the season rating (and the 2026-27 prior, whose player game logs are not captured yet) is a follow-up |
| `nba_joint_impact.JOINT_IMPACT_PARAMS` (thirteen settings each for the NBA and the WNBA); a priori: `LOW_POSS` (2,000), `DEFAULT_AGE` (27) | `tools/models/joint_impact/fit.py` | tracked. Gauss-Newton on the margins of next season's games, from the ratings frozen a season earlier, seasons 1997 to 2026; results and the one test left are in the script and in `result_{nba,wnba}.json` beside it. No published file reads this rating. |
| `nba_current_impact.CURRENT_IMPACT_ENTRY_SD` (0.983), `CURRENT_IMPACT_SEASON_SD` (0.417), `CURRENT_IMPACT_TEAM_SD` (0.026), `CURRENT_IMPACT_DRIFT_SD` (0.0115 per sqrt day); a priori: `CURRENT_IMPACT_LEVEL_SD` (0.05), `CURRENT_IMPACT_NOISE_VAR_FALLBACK` (1.3), `CURRENT_IMPACT_PRIOR_WINDOW_DAYS` (365) | `tools/fit_current_impact.py` | tracked. `inputs` builds weekly box priors from the BB-D38 run (`tools/fit_box_prior_v2.py`, local release assets and the -raw store); `fit` chooses the four SDs by Nelder-Mead on the 28-day forward MSE of NBA 2007-2013 (filter from 2006, the first strictly walk-forward prior season; it stopped at its 80-evaluation cap on a surface flat to 1e-6, so the team SD and the drift are not identified: zeroing either moves the gate error by under 0.03 bp); harness settings chosen a priori: `STEP_DAYS` 7, `HORIZON_DAYS` 28, `REF_POSS` 20,000, `BOOT` 10,000, the Nelder-Mead start (1.8, 1.0, 0.5, 0.05) and x1.65 simplex, `BASELINE_PENALTY_GRID`; `gate` / `report` score 2014-2026 against the season-to-date `nba_reml_rapm` (also at the window prior and at a penalty tuned on 2007-2013) with a season-cluster bootstrap. `tests/fixtures/bb_current_impact` commits `fit.json` / `gate.parquet` / `report.json`; `tests/tools/test_fit_current_impact.py` checks the constants equal `fit.json`, re-derives the margins and holds the gate floors. Cadence: TODO, no workflow runs it; publishing a daily current rating is a follow-up |
| `nba_stat_memory.NBA_STAT_MEMORY` (per box stat: form, padding, half-life or daily drift, new-season and team-change terms) | `tools/fit_stat_memory.py` | tracked. For each of 13 stats, Nelder-Mead on the 28-day forward squared error (weekly dates, weighted by the exposure a player then had) in two forms, exponential decay and a scalar Kalman filter; games read from 2003-04. Form and evidence: tuned on 2007-2010 and scored on 2011-2013, where the chosen form beats a 365-day window with tuned padding in all three seasons for every stat (error cut 2.2% for three-point percentage to 23.9% for minutes); Kalman for every stat but personal fouls. The constants are then the chosen form refit on 2007-2013. The new-season term is near zero for most stats and weakly identified. A priori: `STEP_DAYS` 7, `HORIZON_DAYS` 28, `WINDOW_DAYS` 365, the starts and the 160-evaluation cap. No season after 2013 is read: 2014-2026 is the `nba_current_impact` holdout. This is evidence about forecasting box stats; the rating's is the next row. Nothing published uses these. `tests/fixtures/nba_stat_memory` commits `fit.json`; `tests/tools/test_fit_stat_memory.py` holds the constants and floors to it. Refit policy: with the rating, by hand |
| `nba_stat_memory.NBA_STAT_MEMORY_PARAMS` (entry 0.9465, season 0.3565, team 0.0516, drift 0.0233 per sqrt day) | `tools/fit_current_impact.py`; box priors and gate: `tools/gate_stat_memory.py` | tracked. The `nba_current_impact` filter's shock SDs when its prior is the per-stat line: `fit_current_impact.py fit` on the `stat` priors, 28-day forward error of 2007-2013, stopped at its 80-evaluation cap like the published ones. The box prior is retrained on the per-stat features (one walk-forward model a season, 2006-2027). Gate, scored once on 2014-2026 (2026-12-22) against the published rating: squared error 0.53 bp lower (95% 0.28..0.76 over whole seasons), 12 of 13 seasons, and no harm in the first four weeks, after a team change or with rookies. **Those seasons are used up**: the tool refuses to score them again, and a changed version needs new games. Not published; before it can be, it has to stay ahead of the published rating over the rest of 2026-27 (`gate --seasons 2027 2027 --since 2026-12-22`). `tests/fixtures/nba_stat_memory` commits the models (`box_prior_models.json`), `fit_params.json` and every date's squared error (`gate_scores.parquet`); `tests/tools/test_gate_stat_memory.py` re-derives the verdict from them. NBA only. Refit policy: with `NBA_STAT_MEMORY`, by hand |
| `nba_stat_combine.NBA_STAT_DECAY`, `NBA_STAT_KALMAN` (per box stat: both forms of the memory); a priori: `FIRST_SEASON` (2000), `MIN_SEASONS` (3), the ridge's penalty grid and the trees' settings | `tools/fit_stat_memory.py`; box priors and gate: `tools/gate_stat_memory.py --version combine` | tracked. The two dictionaries are the 2007-2013 refit of each form in `tests/fixtures/nba_stat_memory/fit.json`, at four significant digits. No fitted combiner ships: `fit_stat_combiner` fits a ridge and boosted trees on its misses for each season from the seasons before it. Nothing published uses them. Not yet scored on unread seasons: 2014-2026 is used up, and the rule for the one 2026-27 score, written 2026-12-31, is in `tests/fixtures/nba_stat_memory/README.md` |
| `wnba_current_impact.WNBA_CURRENT_IMPACT_ENTRY_SD` (1.661), `WNBA_CURRENT_IMPACT_SEASON_SD` (0.526), `WNBA_CURRENT_IMPACT_TEAM_SD` (0.183), `WNBA_CURRENT_IMPACT_DRIFT_SD` (0.00455 per sqrt day); a priori: `WNBA_BOX_PRIOR_PAD_POSS` (325, the NBA's quarter-season rule on WNBA possession counts), `WNBA_CURRENT_IMPACT_NOISE_VAR_FALLBACK` (1.2); shared with the NBA as a priori choices: the level SD, the 365-day window and the box prior's half-life, ridge alpha and age center | `tools/fit_box_prior_v2.py --league wnba`, `tools/fit_current_impact.py --league wnba` | tracked. The box prior is trained on WNBA seasons only (career RAPM target at the WNBA `RAPM_PENALTY`, walk-forward from 2006) and gated against plain RAPM (the WNBA has no adjusted-RAPM prior); the filter SDs are fit on WNBA 2007-2013 and gated on 2014-2026 exactly as the NBA's (Nelder-Mead stopped at its 80-evaluation cap; the team SD and drift are weakly identified). `tests/fixtures/wnba_box_prior_v2` and `tests/fixtures/wnba_current_impact` commit the gates, `fit.json` and the `partition.json` / `meta.json` sidecars; `tests/tools/test_fit_wnba_current_impact.py` holds the floors. Published by wehoop-wnba-stats-data `wnba_model_publish current-impact` (pending its NM-0407 PR; release `wnba_current_impact`) with the per-season models in its `models/box_prior_v2.json`. Gate ablations: without the season shock 0.34 bp lower (95% -0.98..+0.36), without drift 0.006 bp lower; kept as fitted. Cadence: refit by hand each off-season (the commands in `tests/fixtures/wnba_current_impact/README.md`), no workflow runs either fitter with `--league wnba`; the weekly in-season publish has no schedule yet |
| `wnba_current_impact.WNBA_STAT_MEMORY` (per box stat: form, padding, half-life or daily drift, new-season and team-change terms) | `tools/fit_stat_memory.py --league wnba` | tracked. The NBA procedure on WNBA games: each of 13 stats tuned on 2007-2010 and scored on 2011-2013, where the chosen form beats a 365-day window with tuned padding in all three seasons (error cut 2.6% for three-point percentage to 23.3% for minutes), then refit on 2007-2013. No season after 2013 is read. Nothing published uses these. `tests/fixtures/wnba_stat_memory` commits `fit.json`; `tests/tools/test_fit_stat_memory.py` holds the constants and floors to it. Refit policy: with the rating, by hand |
| `wnba_current_impact.WNBA_STAT_MEMORY_PARAMS` (entry 1.5819, season 0.5131, team 0.0312, drift 0.00562 per sqrt day) | `tools/fit_current_impact.py --league wnba`; box priors and gate: `tools/gate_stat_memory.py --league wnba` | tracked, **did not pass its gate**. The WNBA filter's shock SDs when its prior is the per-stat line, fitted on 2007-2013 (stopped at the 80-evaluation cap; the team SD and drift are weakly identified), with one walk-forward box prior a season, 2006-2013. On those same seasons squared error is 1.41 bp below the published rating's (95% 0.70..2.20, 7 of 7 seasons), which is in-sample. Gate, scored once on 2014-2026 (2026-12-26) by the NBA row's rules: squared error 0.73 bp lower, but the 95% range over whole seasons is -0.25..1.70 (9 of 13 seasons better), so the certainty rule fails; the three no-harm rules hold. **Those seasons are used up** and the tool refuses them. The published WNBA rating stays as it is. `tests/fixtures/wnba_stat_memory` commits the models to 2013, `fit_params.json` and every date's squared error (`gate_scores.parquet`); `tests/tools/test_gate_stat_memory.py` re-derives them. Refit policy: with `WNBA_STAT_MEMORY`, by hand |
| `tools/models/cbb_blended_rating/constants_mens.json` (one blended college player rating, men: box moments, starting-value coefficients, ridge penalties, range and carry-over factors) | `tools/models/cbb_blended_rating/run.py fit` | tracked. Settings from fixed grids and closed-form ridge coefficients on the stints after February 1 of 2014, 2016-2020 and 2022. The pass rule was written first; 2023-2026 were scored once after the constants were committed (`result_mens.json`). It beat the box-only rating (3 of 4 seasons one by one) and the on-court-only rating (4 of 4). **Those seasons are used up**: `score` refuses a second run while the result file exists, and a changed version needs new games. Not published. Refit policy: by hand |
| `tools/models/cbb_blended_rating/constants_womens.json` (the same rating for women, its own fit) | `tools/models/cbb_blended_rating/run.py fit --league womens` | tracked. The men's procedure on 2013-2015, 2019, 2020 and 2022, the seasons whose lineups pass the fitting rule. 2023-2026 were scored once after the constants were committed (`result_womens.json`). It beat the box-only rating and the on-court-only rating, at half weight and at the women's own 0.75 for each season back, in 4 of 4 seasons one by one. **Those seasons are used up**, as for the men. Not published. Refit policy: by hand |
| `tools/models/mbb_team_insights/frozen.json` (men's college teams: 0.7519 points per 100 possessions lost per share of minutes and rating gap of a missing player, the home edge 4.534 + 0.867 x (ln(attendance / 1,000) - 1.033) per 100 possessions, 3.154 in 2021, and the five usual keys) | `tools/models/mbb_team_insights/study.py tune` | tracked. Least squares on 2015 to 2022 without 2021, rules fixed in `PLAN.md` before any score. 2023-2026 were scored once after the settings were committed (`result.json`, `RESULT.md`): the missing player and the home edge passed, a team's own keys did not. **Those seasons are used up**; `tune` and `check` refuse to run again. Used by preview pages only. Refit policy: by hand |
| `mbb_ncaa_rapm_league.DEFAULT_RIDGE_LAMBDA` (1000.0) | `tools/fit_ncaa_rapm_lambda.py` | tracked (moved from untracked `dev/ncaa_rapm/fit_lambda_league.py`) |
| `nba_shot_value_constants.TALENT_SHRINKAGE_K["00"]` (58.1) / `["20"]` (70.1) | `tools/fit_nba_shot_shrinkage_k.py` | tracked (moved from untracked `dev/nba_shot_value/fit_shrinkage_k.py`); fitted once per model the expectation comes from, on the committed NBA 2022-23 fixture (`tests/tools/test_fit_nba_shot_shrinkage_k.py` reruns both): `--model location` gives 58.1, the NBA's (its default model, threes on the zone value, refit 2026-11-25; was 70.1 on the zone table), and `--model zone` gives 70.1, which the G League reuses (scored from the zone table, no G League fixture). Refit `"00"` after every `nba_shot_make.ubj` refit |
| `nba_shot_value_constants.TALENT_SHRINKAGE_K["10"]` (60.0) | none | **seeded placeholder**, not a fit: no WNBA shot fixture is committed |
| `team_luck.PYTHAG_EXPONENT` (nba 14.02, wnba 10.64, mbb 8.07, wbb 6.80) | `tools/fit_team_luck_pythag.py` | tracked; reruns to the frozen values on the committed `tests/fixtures/bb_team_luck` records (`tests/tools/test_fit_team_luck_pythag.py`); refit when `SPANS` is extended |
| `player_war.REPLACEMENT_LEVEL` (nba -1.98, wnba -3.18, mbb -1.66, wbb -1.99) and `player_war.PTS_PER_WIN` (nba 31.56, wnba 31.31, mbb 38.91, wbb 47.10) | `tools/fit_player_war.py` | tracked; reruns to the frozen values on the committed `tests/fixtures/bb_player_war` player-seasons and `bb_team_luck` records (`tests/tools/test_fit_player_war.py`); refit every year after the season, moving `SPANS` forward a season and re-deriving the holdout gates (the replacement level drifts up with roster depth; the college holdout seasons sit 0.23 / 0.42 per 100 above the frozen level) |
| `team_strength.RIDGE_LAMBDA` (nba 1600, wnba 800) and `team_strength.COLLEGE_RIDGE_LAMBDA` (mens 200, womens 50) | `tools/fit_team_strength_ridge.py` | tracked; season-disjoint, game-grouped CV (NBA 2022-2026, WNBA 2021-2025, college 2016-2020 + 2022-2023, kept disjoint from the 2024-2026 method comparison in `tools/compare_college_team_strength.py`); refit when the possessions releases are rebuilt |
| `team_strength.COLLEGE_RIDGE_PRIOR_REGRESSION` (mens 0.6307, womens 0.6868), `team_strength.COLLEGE_RIDGE_PRIOR_LAMBDA` (mens 400, womens 200) and `team_strength.COLLEGE_RIDGE_PRIOR_TARGET` (both `conference`), the college possession ridge's last-season prior | `tools/fit_college_ridge_prior.py` | tracked; penalty chosen per target and the target chosen on an as-of walk of 2022-2023 only (the conference target's best train MAE is lower than the league target's in both leagues, both penalties interior to the grid; the test derives the target from the fit's train MAEs) and scored on 2024-2026, disjoint from the train seasons and from `COLLEGE_RIDGE_LAMBDA`'s fit seasons. The holdout confirms the choice overall (-0.036 MAE men's, -0.022 women's); it is not untouched: `tools/compare_college_team_strength.py` and the 2026-11-25 league-target fit scored it before. The fit's `--out` is committed as `tests/fixtures/bb_team_strength/ridge_prior_{mbb,wbb}.json` and `test_the_prior_constants_are_the_committed_fit` pins the constants to it. `CONFERENCE_MIN_TEAMS` (7) is set to the Elo season-start rule's value, not fit. Refit each year after the college season ends, moving the train and holdout seasons forward |
| `mbb_prediction_constants.PRESEASON_PRIOR` (mens regression 0.8, `target="conference"`; womens 0.6, `target="league"`; weight, new-team quantile, rating sd) | `tools/fit_preseason_prior.py` | tracked; fit on weekly as-of cutoffs of 2012-2022 (no 2021) and scored on 2023-2026 (2026-11-03). The men's conference target (owner-approved 2026-12-03) is `--target compare`, committed as `tests/fixtures/bb_college_season/preseason_prior_{mbb,wbb}.json` and pinned by `test_preseason_prior_constants_are_the_committed_fit`: chosen on train (log loss 0.56085 at regression 0.8 against the league target's 0.56140 at 0.9), it scores -0.00090 holdout log loss against the league target, lower in every holdout season (+- 0.00015 clustered by game; 0.00021 from the four season means, which the test also checks). The holdout is not untouched: the 2026-11-03 fit, the pregame calibration and an earlier compare run scored it before. On 2025 it moves NET agreement 0.9946 -> 0.9939 (that gate was re-based with it) and costs one exact seed. The men's `PREGAME_PROB_CALIBRATION` verdict was reached on the league-target blend and is not re-run. Women's keep the league target until their `k`, fit on the league-target prior, is refit with the switch. Refit each year after the college season ends. There is no offline re-derivation: the fit reads the ESPN releases over the network, and the committed `--out` predates the `new_team` field (0.23 is the 2026-11-03 value) |
| `rate_gates.TEAM_MIN_N` and `rate_gates.ON_OFF_MIN_N` (the rank sample gates of the basketball team, lineup and on/off season tables: each rate's split-half r = 0.5 sample, rounded up to two significant figures) | `tools/fit_rate_gates.py` | tracked; reruns to the frozen values on the committed `tests/fixtures/bb_rate_gates` curves (`tests/tools/test_fit_rate_gates.py`, which also scores the holdout seasons); refit every year after the college season ends (April), moving `SPANS` forward a season, and re-derive the holdout floors. The on/off gates were refitted on 2026-11-17 with the NBA / WNBA off side over the player's span with the team, one span per season type, as `player_on_off(tenure=True)` counts it (sportsdataverse-py #1218): NBA `off_rtg_diff` 2400 -> 2500, `def_rtg_diff` 3400 -> 3900 and `net_rtg_diff` 7900 -> 7100, WNBA `off_rtg_diff` 720 -> 750; NBA `net_rtg_on` 3200 -> 3100 is release drift since the 2026-11-06 fit. Refitted again on 2026-11-18 on the listed-games span of sportsdataverse-py #1240 (it opens at the first listed game, box-score DNP or inactive list, and closes at the last where every game names everyone who played; `SPAN_VERSION` 3): NBA `def_rtg_diff` 3900 -> 4000 and `net_rtg_diff` 7100 -> 7300, WNBA `off_rtg_diff` 750 -> 780 (holdout 0.351 -> 0.370); the `_on` curves are unchanged. Owner ruling (2026-11-17): WNBA on/off `net_rtg_diff` is never ranked (`math.inf`), not a fitted value: its train M is 2333 (a 2400 gate), but its 2023-2025 span holdout curve never comes near half signal (r -0.04 to 0.37, fitted M past twice the largest sample); `OWNER_NEVER_RANKED` in the test pins it. Owner-accepted exceptions (owner decision 2026-11-09): WNBA gates that stay ranked under a third signal on the unseen 2023-2025 seasons (holdout r = gate / (gate + holdout M)): team `pace` 7 games 0.331 and on/off `off_rtg_on` 610 possessions 0.263 (0.267 on the 2026-11-06 fixture, release drift); on/off `off_rtg_diff` (720, 0.314) left the list at the span refit (750, 0.351). For those two, re-measured season by season on the current releases (possessions PIPELINE_VERSION 7; sportsdataverse-py #1142) no data or source defect drives them: the gates refit to the same values (holdout `off_rtg_on` 0.263, `off_rtg_diff` 0.312, `pace` 0.331), on-court possessions tie out to the team's, no fit season predates 2015, and the team offensive rating of both sources drops on 2023-2025 as `off_rtg_on` does; pace's dip is 2025 alone. The figures are the gate fit's inputs: pace is ESPN box possessions per game (the table's own possession-table pace scores 0.44 at the gate), and the on/off halves include playoff games (regular season alone: `off_rtg_on` 0.35, `off_rtg_diff` never half signal). `test_low_holdout_rates_are_the_accepted_exceptions` pins exactly these. The college team gates were refitted on 2026-11-26 with the team-box possession estimate at the college free-throw weight 0.475: MBB `off_rtg` 270 -> 280, `def_rtg` 460 -> 450, `tov_pct` 450 -> 460, the rest unchanged; holdout median / worst reliability MBB 0.4919 / 0.4301 before and after, WBB median 0.5029 -> 0.5026, worst 0.4116 |
| `rate_gates.IMPACT_MIN_N` (the possessions at which each `player_impact` rating is half signal, for the 13 league and rating pairs that also hold on later seasons) | `tools/evaluate_impact_gates.py` | tracked; the committed refit curves give the same 13 values (`tests/contracts/test_evaluate_impact_gates.py`). Train: current-era regular seasons through 2023; 2024 supplies priors only; held out: 2025 and 2026, where each value must score r of at least 0.5 (0.510 to 0.708 observed). An earlier analysis had used the same two seasons, so 2027 is the first untouched one. WNBA `obpm`, `o_adj_rapm` and `adj_rapm` fall short, and plain RAPM and defensive adjusted RAPM never reach half signal within the samples seen, so none of them has a value |
| `nba_season_sim.HFA_PSEUDO_POSS` (NBA 80,000, WNBA 10,000 non-neutral possessions) | `tools/fit_pro_hfa_shrink.py` | tracked; reads the `{nba,wnba}_stats_possessions` / `_schedules` release assets (network) for the train seasons only (NBA 2018 2019 2022 2023, WNBA 2018 2019 2021) and writes `tests/fixtures/nba_prediction/hfa_shrink_<lg>.json`, which `tests/nba/test_nba_season_sim.py` checks the constants against (no offline re-derivation: the fit needs the releases). The BB-D25 holdout (`tools/models/nba_prediction/wp_model_cards.py`, NBA 2024-2026, WNBA 2024 2025) scored the frozen values. Refit policy: frozen; refit when the train seasons move forward or the possessions releases are rebuilt, and then re-run the BB-D25 holdout and the `rated_priors` backfill |
| `_win_expectancy_model._MLB_RUN_COUNTS` (MLB 2015-2026 plate appearances by base-out state and runs to the end of the half) and `MLB_PRIOR_WEIGHT` (30,000 PAs per state) | `tools/fit_mlb_run_distribution_prior.py` | tracked; `counts` reads the `mlb_pbp` / `mlb_runners` / `mlb_schedule` release assets (network), `report` reruns offline on the committed `tests/fixtures/mlb_run_distribution`; the weight has the lowest log loss on the held-out half of each season's games, the prior coming from the other eleven seasons |
| `college_run_expectancy._PRIOR_WEIGHT` (100 PAs per base-out state of the MLB prior in the college win expectancy) | none | **seeded**, not a fit: no season of college plays is committed |
| `paper_index` weights | `game-on-paper-app` `python/tools/fit_paper_index.py` (`43fd699f`) | tracked in that repo |
| `nfl_prediction_constants.RatingsConfig.ridge_lambda` (25) | `tools/models/nfl_prediction/fit_ridge_lambda.py` | tracked; `reproduce` re-derives the original one-season fit (2023 weeks 6-18, argmax 25) offline from the committed fixtures; `run` reads nflverse play-by-play and schedules 2006-2025 and 2026 to date (network), rates each week from earlier weeks only as `nfl_ratings` does, and scores every penalty walk-forward, writing `tools/models/nfl_prediction/ridge_lambda_constants.json` (+ `.sha256`); `tests/nfl/test_nfl_ridge_lambda_fit.py` pins both. Its decision rule recommends 1600: the walk-forward choice (400 for 2011-2018, 1600 for 2019-2025) beats 25 by 0.103 pregame MAE (95% CI 0.054-0.157) and 0.005 log loss, but not on ECE or winner accuracy. The gain is mostly scale, not schedule adjustment: at 1600 `adj_net` is 0.13x (week 6) to 0.34x (season end) the unadjusted net EPA per play, against 0.89x and 0.97x at 25, and one pregame slope per games bucket cuts the gain to 0.043. The value is not identified (MAE flat from 400 to 3200). Before its two amendments (a wider grid, the production estimator) the rule recommended 400; the json replays each. Not adopted, pending the owner (a `nfl_ratings_weekly` rebuild, and the QB layer's 2026 score uses the shipped spine as its baseline) |
| `nfl_prediction_constants.PROP_CONSTANTS` | `tools/models/nfl_prediction/fit_props.py` | tracked; rewritten 2026-12-30 for the lost July script. On the committed 2023 player games every prior and kappa comes out again exactly, and the three spreads to 0.5% (`spreads` reads nflverse plays, revised since July). `tests/tools/test_fit_nfl_projection_constants.py` reruns the offline fits |
| `nfl_projection_constants.POSITION_CONSTANTS`, `nfl_availability.EB_PRIOR_SEASONS` / `AVAIL_RECAL`, `nfl_draft_model.DEFAULT_LAM` | `tools/models/nfl_projection/fit_constants.py` | tracked; rewritten 2026-12-30 for the four lost July scripts, offline on `tests/fixtures/nfl_projection` (2020-2023, draft classes 2000-2019; 2024 is never read). Availability and the fantasy lines come out exactly, the shrinkage weights and damping exactly with k within 0.0005 points a game of the least error, and the draft penalty at the start of its plateau. The plateau rule (0.005 of rank correlation) is new: the lost script named the knee without one |
| `nfl_prediction_constants.NFL_CONSTANTS`, `NFL_SUMMARY_PREDICTION` | `tools/models/nfl_prediction/fit_pregame.py` | tracked; `reproduce` re-derives `NFL_CONSTANTS["modern"]` offline from the committed 2023 fixtures; `run` reads `nfl_model_pbp`, `nfl_team_summaries`, `nfl_ratings_weekly` and schedules 2006-2025 (network), fits walk-forward by season and writes `tools/models/nfl_prediction/pregame_constants.json` (+ `.sha256`); `NFL_SUMMARY_PREDICTION` (Game on Paper's input, the team summaries' `net_adj_epa`) comes from it and the `spine` refit of `NFL_CONSTANTS` is reported, not adopted, until the QB layer's 2026 score; `tests/nfl/test_nfl_pregame_fit.py` pins both |
| `nfl_prediction_constants.QB_LAYER_CONSTANTS` (`k`, `gamma`, `league`, `replacement`, `p_start`) | `tools/models/nfl_prediction/fit_qb_layer.py` | tracked; reads nflverse play-by-play 2006-2025, schedules and injury reports 2015-2025 (network) and writes `tools/models/nfl_prediction/qb_layer_constants.json` (constants, counts, the k and gamma profiles); `tests/nfl/test_nfl_qb_layer.py` pins the constants to it. No 2026 row is read: the layer is pre-registered for one out-of-sample score on 2026 weeks 5-18 (`tools/models/nfl_prediction/score_qb_layer.py`), and nothing is refit before that score |
| `nhl_player_impact_constants.LEAGUE_CONSTANTS["nhl"].league_xg_rate_pp` / `league_xg_rate_pk` (4.98) | `tools/fit_nhl_special_teams_rates.py` | tracked; reads the `nhl_pbp_full` / `nhl_shifts` release assets (network, under a minute a season), scores them with the published `nhl_xg_models` boosters and pools every special-teams stint's power-play xG per 60. No offline re-derivation test. Refit 2026-11-17 after `build_stints` stopped dropping eventless intervals and stopped carrying a strength across an unexplained skater-count change (was 5.91), and 2026-12-24 on the rebuilt season files (was 4.99). Refit after every xG retrain, since the rate is on the boosters' scale. `get_constants("nhl", "v2")` holds the rate on the `nhl_shot_quality` scale (5.00, `--xg-model v2`, 2022-23 to 2025-26: 5.05, 5.04, 4.89, 5.03). The PWHL has its own row |
| `nhl_player_impact_constants.LEAGUE_CONSTANTS["nhl"].replacement_ev_off` / `replacement_ev_def` / `league_xg_rate_ev` (2.36 / 2.64 / 2.55) | `tools/fit_nhl_replacement_level.py` | tracked; reads the `nhl_pbp_full` / `nhl_shifts` release assets (network, two to three minutes a season), scores them with the published `nhl_xg_models` boosters, fits the 5v5 RAPM the WAR uses and takes the TOI-weighted RAPM of the skaters below the league-wide top 18 x n_teams by 5v5 TOI as the replacement level (a league-wide cut, since skaters change teams and the shift chart has no positions) (`tests/tools/test_fit_nhl_replacement_level.py` checks the pooling and the pool offline; no offline re-derivation of the values). Refit 2026-12-24 (was 2.26 / 2.91) at the ridge penalty the longer `rapm_lambda_grid` selects, 40000 in every season (the old grid stopped at 5000). Refit after every xG retrain, every rebuild of the play-by-play or shift files, and every change to `build_stints`, the RAPM or its grid. `get_constants("nhl", "v2")` holds them on the `nhl_shot_quality` scale (2.38 / 2.68 / 2.60, `--xg-model v2`, model version 2026-12-24, the same four seasons; refit if the released files differ). The PWHL has its own row |
| `nhl_player_impact_constants.LEAGUE_CONSTANTS["nhl"].goals_per_win` (6.081) | `tools/fit_nhl_goals_per_win.py` | tracked; OLS of wins on goal differential over the 32 clubs of each season from 2021-22 to 2025-26, one intercept per season (SE 0.145). `reproduce` checks the shipped value; `fit` prints any seasons (2009-10 to 2025-26 pooled: 5.719, SE 0.080). It replaced 6.596 on 2026-12-27, so WAR is 8.5% larger: a script that is lost had fitted that on 2024-25 alone with the Rangers and the Islanders added together (`previous` repeats it; with 32 clubs that season gives 5.772, SE 0.336). Tables published before the change still divide by 6.596. Reads the `nhl_schedules` release (network, seconds); `tests/tools/test_fit_nhl_goals_per_win.py` repeats the fit offline. Refit once a season is over |
| `nhl_player_impact_constants.LEAGUE_CONSTANTS["pwhl"]`'s `league_xg_rate_ev`, `league_xg_rate_pp` / `_pk`, `replacement_ev_off` and `replacement_ev_def` (1.92, 5.90, 1.88, 2.14) | `tools/fit_pwhl_impact_rates.py` | tracked; reads the `pwhl_pbp` / `pwhl_shifts` release assets of 2024-25 and 2025-26 (network, under a minute), scores each season with its own fitted `PwhlCoordXGModel` at the strength replayed from the penalties, and pools and ranks as the two NHL tools do. `tests/tools/test_fit_pwhl_impact_rates.py` runs it on five captured games. Refit after a change to the shot model, `replay_strength`, `build_stints` or the RAPM, after a rebuild of the PWHL files, and once a season is over. `goals_per_win` (6.0) is **seeded** |
| `nhl_prediction_constants.LEAGUE_CONSTANTS["nhl"].hfa` / `margin_sd` / `total_scale` / `avg_xgf` (0.0296 / 0.5077 / 2.6943 / 2.04) | `tools/models/nhl_prediction/fit_pregame.py` | The 2026-12-26 shot-model-v2 refit uses the 2022-23 as-of walk for joint Brier optimization of home advantage and margin SD and an OLS slope for total scale. Average even-strength xG uses 2023–26 team games. Mean settled goals (6.19) weights the 2024–26 regular seasons equally. `python -m tools.models.nhl_prediction.replay_pregame --output DIR` runs both passes offline. See `tests/fixtures/nhl_prediction/README.md` for the verified inputs and the original #2125 code needed to reproduce every published setting. The opponent adjustment changed in #2137. The current replay is checked by `tests/nhl/test_nhl_pregame_replay.py`. |
| `nhl_prediction_constants.LEAGUE_CONSTANTS["pwhl"].avg_xgf` / `avg_total_goals` (1.62 / 4.84) | `tools/fit_pwhl_pregame_levels.py` | tracked; reads the `pwhl_pbp` and schedule release assets (network, seconds). Each is the mean of the regular seasons 2023-24, 2024-25 and 2025-26, every season counting once: even-strength xG-for per team and game under the season's own fitted `PwhlCoordXGModel`, and the final score. `--check` fits both on 2023-24 and 2024-25 and scores `exp_total` on later games. `margin_sd` (1.19) is `tools/models/pwhl_prediction/build_pwhl_xg_fixture.py`'s. `hfa` (0.15) and `total_scale` (1.0) are **seeded**. Refit once a season is over |
| `nhl_shot_value.SCORE_VENUE_WEIGHTS` (5v5 shot weights by home lead, -3 to 3) | `tools/fit_nhl_shot_value.py weights` | tracked; reads the `nhl_pbp_full` release assets of 2021-22 to 2025-26 (network), and weights each side by half over its share of the attempts, unblocked shots or expected goals at that lead. No offline re-derivation test. PWHL shots use the same weights: their shares differ by no more than two standard errors at any lead except a tie |
| `nhl_shot_value.TALENT_PRIORS` (`F` 62.0, 0.965; `D` 109.0, 1.010) | `tools/fit_nhl_shot_value.py talent` | tracked; reads the `nhl_pbp_full` release assets of 2010-11 to 2025-26 and rosters (network), fits a Gamma-Poisson prior per position on 2010-11 to 2024-25 and scores it on 2025-26. Refit when the released expected goals change |
| `nhl_shot_value.REBOUND_XG` (0.116) | `tools/fit_nhl_shot_value.py rebounds` | tracked; the mean expected goals of a rebound shot over 2023-24 to 2025-26, scored with the second-generation models. Refit with them |
| `nhl_player_projection.RATE_WEIGHTS` / `TOI_WEIGHTS` / `GAMES_COEFFICIENTS` | `tools/fit_nhl_player_projection.py` | tracked; reads the `nhl_skater_boxscores` release assets of 2009-10 to 2026-27 (network, a few seconds once read) and the NHL's bios report for ages, fits on 2012-13 to 2021-22 and scores the shipped values on 2022-23 to 2025-26 against last season's rate, the plain three-season rate and the league rate, and games also on 2026-27 up to December 22 against the linear fit they replaced (fitted 2026-12-26; every line passes). The numbers and the rule are on [the projections page](./nhl-player-projections.md). Refit when a season's boxscores are rebuilt |
| `mlb_pitching_constants.SIERA_COEF_FITTED` (`siera_like`) | `tools/models/mlb_pitching/fit_era_siera.py` | tracked; OLS of next-season ERA on K%, BB% and GB% over 1,584 pairs of seasons into 2016-2023, 200 batters faced in both. On the 679 pairs into 2024-2026, none in the fit: RMSE 1.071, the average ERA 1.156 (-0.085, 95% -0.118 to -0.051), last season's ERA 1.428, and 1.391 for the seeds it replaced on 2026-12-27, which ran 0.86 runs low. The walk term is within its error of zero (0.97, SE 1.13). `collect` reads the Statcast releases, Retrosheet's pitching lines and the Chadwick register (network, under a minute); `tests/tools/test_fit_mlb_era_siera.py` repeats the report offline |
| `mlb_pitching_constants.LEAGUE_BASELINES`' `league_era` / `league_woba` / `woba_scale` / `pa_per_9` | none (`tools/models/mlb_pitching/fit_era_siera.py` fits them for comparison) | **seeded**, not a fit. `league_era` is within 0.01 except in 2024 (4.15 for a real 4.08), `league_woba` is 0.002 to 0.007 low, `woba_scale` 0.03 to 0.06 high and `pa_per_9` up to 0.5 low, and `x_era` reads 0.07 to 0.24 above the league ERA at the league's average expected wOBA |
| `soccer.team_xg.SHOT_XG` (0.0991) and `PENALTY_XG` (0.7876, 838 of 1,064) | `tools/fit_soccer_team_xg.py` | tracked; reads ESPN's box scores of the five big European leagues, 2022-23 and 2023-24 (network with `--collect`, up to an hour); the choice and the test also read American Soccer Analysis and StatsBomb open data (fitted 2026-12-26; every condition holds). `tests/soccer/test_soccer_team_xg.py` repeats the fit offline. The rule and the numbers are on [the soccer page](./soccer-team-xg.md) |
| `hockeytech._shot_model.PENALTY_SHOT_XG` (0.268, 93 of 347) and `EMPTY_NET_XG` (0.989, 2,194 of 2,219 shots on goal) | `tools/fit_hockeytech_xg.py fit` | tracked; the goal rates of penalty shots and of shots at an empty net in the four leagues' 2024-25 and 2025-26 play-by-play |
| `hockeytech/models/hockey_league_translation.json` (`level`, `source`, usual rates and `games_of_usual`, goals and assists, 19 leagues) | `tools/fit_hockey_league_translation.py --write` | tracked; reads `hockey_player_crosswalk(range(2010, 2027))` (network, ten minutes), fits on 12,535 moves into a league up to 2022-23 and scores them on 3,685 moves in 2023-24 to 2025-26 against the old rate, the newcomers' average and the league averages (fitted 2026-12-27; passes). The numbers and the rule are on [the translation page](./hockey-league-translation.md) |
| `pwhl_player_impact.PWHL_TALENT_PRIORS` (`F` 32.7, 0.941; `D` 28.5, 0.846) | `tools/fit_nhl_shot_value.py pwhl-talent` | tracked; reads the `pwhl_pbp` and roster release assets of 2023-24 to 2026-27 to date (network); fitted on every season, so in-sample |
| `mbb_prediction_constants.LEAGUE_CONSTANTS["mens" / "womens"].hfa` / `margin_sd` / `em_scale` / `avg_tempo` / `bubble_adj_em` (the college pregame model) | `tools/models/mbb_prediction/fit_pregame.py` | tracked since 2026-11-26 (it was the gitignored `dev/mbb_prediction/fit_pregame.py`); offline, reads the committed `tests/fixtures/{m,w}bb_prediction` 2024 fixtures and walks the 2024 season date by date, iterated to a fixed point in `hfa`; `avg_tempo` is that season's mean possessions per 40 minutes. On today's engine it gives the women's values to 2e-4; the men's to 4 dp with `--keep-zero-turnover-games` (the engine's zero-turnover game drop came after the fit). `--score` / `--compare` score two variants paired on later seasons. A refit at the college free-throw weight 0.475 passed its pre-registered 2025-2026 pregame gate; the engine stays at 0.44 by the owner's decision, since the player WAR constants and the recruiting and transfer models fit on it would all need refitting for a negligible gain (`mbb_team_ratings.raw_game_efficiency` comment). `tests/tools/test_fit_pregame.py` checks its clustered SE; no offline re-derivation test of the constants |
| `mbb_prediction_constants.PREGAME_PROB_CALIBRATION` (`womens` 1.1603, `mens` 1.0: the `rated_priors` probability temperature, default prior blend only) | `tools/models/mbb_prediction/fit_pregame_calibration.py` | tracked; pre-registered 2026-12-02. `build` reads the schedule / team-box releases (network) and runs `mbb_pregame_projections` per season; `fit` minimizes pooled TRAIN log loss on 2015-2020 and 2022-2025; `score` is the one 2026 held-out pass, refused a second time. The run records are committed next to the script (`pregame_calibration_frozen.json`, `pregame_calibration_holdout.json`). Women adopted, all four rules passed; men failed R1 and stay 1.0. Refit 2026-12-25 on the conference-target prior (`refit_pregame_calibration.py`, rule in `REFIT_PREREGISTRATION.md`, scored once on 2025-26 and 2026-27 through December 23): neither league passed, so nothing changed. `tests/mbb/test_mbb_pregame_projection.py` pins the constants to the frozen record and the women's value on the real 2025 season |
| `cfb_hierarchical.HIER_MARGIN_SD` (16.15); a priori: `PRIOR_HFA_LOC` / `PRIOR_HFA_SCALE` (2.5 / 3.0) and the EM starts | cfbfastR-cfb-data `python/cfb_model_build/cfb_higher_models/hierarchical.py` (`gate_metrics`, run by `python -m cfb_model_build.cfb_higher_models hierarchical`) | tracked in that repo; `HIER_MARGIN_SD` is the sd of `margin - pred_margin` over the 2015-2025 walk-forward (6,201 games, 2026-11-26) that the stage 34 gate scores its win probabilities with. The priors and starts are copied from the same module, not fitted. The served strengths are refit at call time (no artifact); refit `HIER_MARGIN_SD` with each season-end stage 34 rescore |
| Play-style centers: `nba/models/nba_play_style_{offense,defense}_player.json`, `nba_play_style_defense_team.json`, `mbb/models/{mbb,wbb}_play_style_player.json`, `nba/models/wnba_play_style_player.json` (the frozen k-means centers, labels and k-sweep each `*_play_styles` assigns against) | `tools/models/play_style/fit_play_style.py [--rebuild] [--only <key>]` | tracked; each artifact names its corpus, the corpus sha256 and the script, and the league's test refits the centers from the committed corpus |
| `nfl_player_war.QB_PLAY_SHARE` (0.10) and `nfl_player_war.REPLACEMENT_DEPTH` (RB / WR / TE targets 3 / 4 / 2, RB rushes 3, WR+TE rushes 1, per team) | none: the published nflWAR constants (Yurko, Ventura and Horowitz 2019, the `qb_perc` replacement rule in `ryurko/nflWAR` `3bbaad6`), not fitted here | tracked as method constants. The four varying-intercept models are refit per season at call time by `football.varying_intercepts` (REML); `tests/nfl/test_nfl_player_war.py` holds the port to nflWAR's own output on 2017 weeks 1-6 (counts, players and replacement flags exact; per-play intercepts within 1e-6). No release yet: publishing a table asks the owner first |

## Recovered trainers and frozen legacy fits

All 33 bundled UBJs have cards. Run `python -m tools.models.audit_boosters --check`
for their feature, digest and evidence checks. A card can record missing history.
The four basketball WP trainers and holdouts are already listed above.
Use `--tables --check` for the 36 other model files. The digest registry
`tools/models/table_lineage.json` names the local recipe for each, except the
NFL punt table, a frozen legacy fit. The college punt table is refit with
`tools/fit_cfb_punt_distribution.py`. Gate, importance, metadata and card
sidecars are excluded.
The five historical college player-value trainers now live in
`tools/models/mbb_player_value/`. The embedded paths below identify their original
locations. Run, for example, `python -m tools.models.mbb_player_value.fit_draft OUTPUT`
with `PRED_LEAGUE=mens` or `womens`. Each writes a new candidate outside the package.
The scripts use released inputs plus the 2025 and 2026 captures. Draft, transfer
and recruiting depend on the shipped scoring recipes. Their historical diagnostics
are conditional on those fits, so they do not establish an independent holdout.

Run `python -m pytest -q -s tests/contracts/test_frozen_college_fits.py` to
replay both 2025 and 2026 cohorts against the July 7 fits. The frozen player
seasons, team ratings, rosters, recruits and draft outcomes come from
`e44f3e42bca`. The four game-box captures retain only the trainer's ten
`_GAME_COLS`, in order, from `{league}/player_box/parquet/player_box_{year}.parquet`.

| League | Producer snapshot | 2025 rows | 2026 rows | Matched team games | Draft entrants / picks |
|---|---|---:|---:|---:|---:|
| Men | [hoopR-mbb-data](https://github.com/sportsdataverse/hoopR-mbb-data/tree/3c6b6dd508e96d360e76c14a6a09b266b0778a8e/mbb/player_box/parquet) | 207,623 | 196,876 | 22,996 | 7,356 / 98 |
| Women | [wehoop-wbb-data](https://github.com/sportsdataverse/wehoop-wbb-data/tree/142a9afdc533d033508aa37d809f769bcac628bb/wbb/player_box/parquet) | 164,618 | 168,228 | 21,736 | 7,241 / 65 |

Current boxes shifted BPM coefficients by up to 0.057. The dated boxes
reproduce game-level predictions to within 1e-8. The men's draft artifact
used center assignments for its 150-minute training universe. Scoring only
today's 300-minute role table lost 1,177 assignments. The historical replay
isolates this difference and leaves public eligibility intact. The women's
draft design uses position and team strength. Each draft trainer holds out
one year at a time, then fits both years. On the final design, log picks
agree to within 1e-8 and numerical logistic optimization reproduces
probabilities to within 1e-5. No independent performance claim follows from
these reconstruction checks. Archetype centers, recruiting and transfer
coefficients previously agreed within 6e-12 for both leagues.

## Known gaps

Cited from package source but not tracked. **Lost** means the script is in no
branch's history (`git log --all`) and not on the maintainer's disk: the numbers
it produced are recorded in the source but cannot be re-derived. **Untracked**
means the script exists only in the maintainer's gitignored `dev/` directory;
committing it (under `tools/`, or force-added like the other tracked `dev/`
scripts) closes the gap.

<!-- lineage-gaps:start -->

| cited path | status | cited from |
|---|---|---|
| `dev/mbb_player_value/fit_archetypes.py` | recovered under `tools/models/mbb_player_value/` | `mbb/models/{mbb,wbb}_archetypes.json` |
| `dev/mbb_player_value/fit_box_bpm.py` | recovered under `tools/models/mbb_player_value/` | `mbb/models/{mbb,wbb}_box_bpm.json` |
| `dev/mbb_player_value/fit_draft.py` | recovered under `tools/models/mbb_player_value/` | `mbb/models/{mbb,wbb}_draft.json` |
| `dev/mbb_player_value/fit_recruiting.py` | recovered under `tools/models/mbb_player_value/` | `mbb/models/{mbb,wbb}_recruiting.json` |
| `dev/mbb_player_value/fit_transfer.py` | recovered under `tools/models/mbb_player_value/` | `mbb/models/{mbb,wbb}_transfer.json` |
| `dev/ncaa_rapm/build_name_changes.py` | untracked | `mbb/mbb_ncaa_rapm_input.py` |
| `dev/ncaa_proxy.py` | untracked | `mbb/mbb_ncaa_fetch.py` |
| `dev/t5_xg_reevaluation/xg_model_ideas.py` | untracked | `pwhl/pwhl_xg_proxy.py` |

<!-- lineage-gaps:end -->

Not cited from package source, so outside the test, but still gaps:

- `nfl-data`'s registry lists the NFL QBR fitting script as TODO; the trainer
  named above (`cfb_qbr/qbr_xgb.R`) is the one the 2.7 feature-order fix traced
  the artifact to, not an NFL-trained replacement.

## Publishing a CFB model

The 11 CFB boosters, their cards and gate records (and `cfb_field_position_ep.parquet` and
`punt_distribution.parquet`) are also assets of the `cfb_model_artifacts` release of
`sportsdataverse/sportsdataverse-data`, which cfbfastR reads. The release must say what the bundle
says. `tools/cfb_release_cards.pin.json` pins the release's MANIFEST and cards, and the guard test
`tests/test_cfb_release_cards.py` (every PR and pre-push) fails when a bundled booster ships no card or
is not on the release at that sha256; when a card lacks, or disagrees with the MANIFEST on, `features`
(in order), `n_features`, `objective` or the class count; when a card's top-level `sha256` /
`booster_sha256` is not its booster's; when a card or gate record differs in content or exists on one
side only; or when a bundled parquet the release carries has other bytes. Layout alone (CRLF, indent)
passes. The nightly live-tests workflow runs `tools/cfb_release_cards.py check --live` as its own step,
so a release that moves away from the pin turns that step red.

A CFB model publish ends in an sdv-py PR that changes the bundle. Before that PR merges:

1. Publish the booster through cfbfastR-cfb-data's `cfb_model_publish`. It uploads the booster and the
   trainer's card; from here until the sdv-py PR merges, the nightly `check --live` step is red (the
   release is ahead of the bundle).
2. Copy the booster, card and gate record into `sportsdataverse/cfb/models/` and commit them. Run
   `uv run python tools/cfb_release_cards.py check --live`: the booster rows pass; a card row fails
   when the bundle's card differs from the trainer's card on the release.
3. Run `uv run python tools/cfb_release_cards.py upload`. This dry run lists the cards, gate records and
   tables (the bundled parquets the release carries) whose bytes differ from the release's MANIFEST, layout-only differences included, so it can list a
   file `check` passes. It refuses when the release does not serve a bundled booster (go back to step
   1). It also refuses any card whose shape differs from the card the release serves, or from the
   pinned release card: its key sets at every level, every array's dimensions (a 3 x 7 matrix becoming
   3 x 8) and every value's type. Numeric and text values are not shape, nor are the few
   documentation-only paths no card reader uses (`DOC_ONLY_PATHS`: `caveats`, `holdout_metrics`,
   the overtime live-bound logloss grid and impossible-states note, `feature_semantics`, `gate` and
   `label_rows_by_season`).
   Every cfbfastR that downloads cards parses the release's shape, so a shape change can break them
   (2026-12-15: the `wp_ot_reach` drive-model refit, "non-conformable arguments" on overtime games).
   Ship a cfbfastR release that reads the new shape first, then re-run with
   `--allow-card-shape-change "wp_ot_reach: cfbfastR X.Y.Z reads ..."`: the reason must name every
   changed card and that cfbfastR version, and it goes into the MANIFEST note. A card on neither the
   release nor the pin passes; any other card whose old shape cannot be read refuses. `check` flags a
   card whose shape differs from the release's, and `snapshot` prints the cards whose shape moved on
   (or that left) the release since the last pin. Step 1's `cfb_model_publish` refuses a trainer's card the
   same way, with the same `--allow-card-shape-change`; it vendors this tool's shape code, and a test in
   each repo pins that code's hash.
   The owner then runs `uv run python tools/cfb_release_cards.py upload --publish`, which refuses a
   bundle with uncommitted changes. It replaces those files with the bundle's, uploads MANIFEST.json
   last, stamps the timestamp sidecars, re-checks the release and rewrites the pin. If the MANIFEST
   upload fails, the error names the saved MANIFEST file and the `gh release upload` command that
   restores it.
4. If step 3 had nothing to upload, run `uv run python tools/cfb_release_cards.py snapshot` to re-pin.
   Commit the pin with the bundle change; the guard test then passes, and so does the next nightly.

Never write the pin from the bundle: `snapshot` reads only the live release. It refuses a release
whose MANIFEST disagrees with its own assets for a file the bundle carries, and warns about the rest.

## Adding a model

Cite the fitting script by a path that is tracked: put a new fitter under
`tools/fit_<what>.py` (the `tools/fit_cfb_wp_overtime.py` pattern) rather than in
the gitignored `dev/`, add the artifact's row above, and label any value that is a
seed rather than a fit as seeded where it is defined.
Then give the model its `tools/models/model_ledger.json` row, with the lifecycle
fields below.

## Lifecycle: baseline, retire rule, coverage, sign stability

Each `model_ledger.json` row (schema 1.1) carries `baseline` (the model it was
shown to beat or tie on held-out data), `primary_metric` (that comparison's metric
and SE clustering), `adoption_margin` (its paired `model - baseline` difference,
negative = better), `status` (`active`, `baseline_tied` or `retired`; `baseline_tied` marks a
model that ties its baseline by construction) and `lifecycle_note` (the
evidence, or why a field is null). An optional `reserved_seasons` list names seasons another
study holds back (WNBA 2022, 2023 and 2026 for the sim-vs-market spec); the retire rule and
`coverage.py` refuse to score them. Fill them from committed evidence only; a field
the evidence does not hold stays null with the reason in the note.
`uv run python tools/models/lifecycle/retire.py --check-ledger` checks them, and
`tests/tools/test_model_lifecycle.py` runs that check.

Three checks run on shipped models, each reported first; one becomes a gate only by
an owner decision:

- **Retire rule** (`tools/models/lifecycle/retire.py`). After each completed season
  past the holdout, score the model once against its baseline (same metric,
  paired, same clustering, no refit). Two consecutive seasons whose upper 97.5%
  bound of `model - baseline` is at or above 0 (consecutive scored seasons: a
  season with no record between two failures does not break the run), or one season worse than the
  baseline by more than the adoption margin's magnitude (`abs(adoption_margin)`;
  the ledger stores a gain as negative) at 1.96 SE (its lower 97.5% bound above
  it), make it a RETIRE-candidate. The latest
  season failing alone is WATCH; before any season is scored it is UNSCORED. A
  `baseline_tied` row ties every season by construction, so for it only the margin
  trigger runs (a margin of 0 when the ledger states none) and it is never WATCH. The rule
  runs only on a row with both a `baseline` and `holdout_seasons`. Retiring is the owner's call: `status: retired`
  with `retired_reason`, one release of warning through
  `sportsdataverse/_deprecation.py`, then the function returns the baseline. A
  retired model is re-adopted only on a new fit with its own holdout.
- **Win-total coverage** (`tools/models/lifecycle/coverage.py`) for the NBA / WNBA
  season sim: realized wins against the sim's 50 / 80 / 95% intervals at the
  preseason and an in-season cutoff, on seasons outside the fit, clustered by
  season. Only seasons outside every fit on the sim's path count (NBA and WNBA
  2010-2017); NBA 2024-2026 and WNBA 2024-2025 sit inside the rest-and-travel fit or
  the ridge penalty's cross-validation, so they are scored only with `--near-holdout`
  and labeled. It also checks that the rating draw widens the
  preseason 80% intervals at least 1.5 times; if it doesn't, that is a bug.
- **Sign stability** (`tools/models/lifecycle/signs.py`) for a model refit per
  season: a coefficient whose sign flips between folds with both estimates more
  than 2 SE from zero is a finding, and it puts the model on WATCH at its next
  season.
