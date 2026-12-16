<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`nfl_ep_wp` fixtures](#nfl_ep_wp-fixtures)
  - [`espn_opening_penalty_2006_2008.parquet` (ACC-0355)](#espn_opening_penalty_2006_2008parquet-acc-0355)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# `nfl_ep_wp` fixtures

Real (not synthetic) nflverse play-by-play rows, captured so the EP / WP / CP
feature-convention regression tests in `tests/nfl/test_nfl_ep_wp_real_rows.py`
run offline against the bundled `sportsdataverse/nfl/models/*.ubj` boosters.

| File | Provenance | Captured |
|---|---|---|
| `kickoff_rows_2014_2025.parquet` | `load_nfl_pbp([season])` for each season 2014–2025 (nflverse `play_by_play_{season}.parquet` releases), rows with `play_type == "kickoff" \| kickoff_attempt == 1`, every k-th row so 40 rows/season spread across games (480 rows). Carries the raw model inputs plus nflverse's own `ep` / `wp` / `vegas_wp` renamed `nflverse_*`, `receive_2h_ko` derived on the FULL game (first non-null `defteam`, as `_add_wp_aux` does), and `next_play_yardline_100` (the following play's `yardline_100` — after a touchback, the spot the RULE actually put the ball on). | 2026-09-01 |
| `pass_rows_2023.parquet` | `load_nfl_pbp([2023])`, rows with `play_type == "pass"`, non-null `air_yards` and `cp`, every k-th row (300 rows). Carries the CP / xYAC model inputs plus nflverse `cp` / `xyac_mean_yardage` renamed `nflverse_*`. | 2026-09-01 |
| `overtime_games.parquet` | `load_nfl_pbp([season])` for 2010 / 2014 / 2019 / 2023 / 2025 — the **whole** first overtime game of each season by sorted `game_id` (`2010_01_ATL_PIT`, `2014_01_BUF_CHI`, `2019_01_DET_ARI`, `2023_01_BUF_NYJ`, `2025_02_NYG_DAL`; 976 rows, 96 of them overtime). One game per overtime rules era, labeled in `rules_era_label`. Whole games, not sampled rows, because the overtime overlay's `First_Drive` is a per-game minimum and `enrich_nfl_pbp`'s feature substitution and non-play fill are game-scoped — a sampled frame would score differently from production. Carries nflverse's own `ep` / `wp` / `vegas_wp` renamed `nflverse_*`, from before nflfastR's overtime model (#644): its overtime values are stale, so `test_nfl_ot_wp.py` joins the games' overtime rows to `overtime_wp_rows.parquet` instead. | 2026-09-02 |
| `overtime_wp_rows.parquet` | `tests/fixtures/nfl_ep_wp/record_overtime_wp_rows.py`: `load_nfl_pbp([season])`, every overtime row (`qtr > 4`) of the first regular-season and first postseason overtime game of 2010, 2011, 2014, 2015, 2017 and 2019-2025 by sorted `game_id`, plus the three 2025 answering two-point tries, every 2019-2025 overtime 4th-down throw short of the line to gain, a throw at the gun, a postseason end-zone throw and `2015_06_DEN_CLE` (whose `drive` and `fixed_drive` differ on valued overtime rows); 28 games, 551 rows, every rule key of the overtime model. nflverse's own `wp` / `vegas_wp` / `wpa` / `air_wpa` / `yac_wpa`, produced by nflfastR's overtime model (nflverse/nflfastR #644); `receive_2h_ko` derived on the full game. | 2026-12-15 |
| `overtime_states.csv`, `overtime_states_oracle.csv` | 12 constructed overtime states for the branches no live play in `overtime_wp_rows.parquet` reaches (a touchdown that leaves the team down one, a tying kick on the second possession, must-score, the kick options, the postseason clock, the spread clamp, a kickoff). `record_overtime_states_oracle.R <nflfastR>` adds nflfastR's own `ot_wp_states()` values (`r_wp` / `r_vegas_wp`, nflfastR 7.0.0 `fd2334e9`). | 2026-12-15 |
| `overtime_try_states.csv`, `overtime_try_states_oracle.csv` | 11 constructed overtime try states (`kind` pat at `p_make` 0 and 1, twopt) that isolate each try outcome `get_2pt_probs` values: a first-possession team up 6/7/8 under both-possess (regular season 2025, postseason 2024), modified sudden death (2023) and sudden death (2016), and an answering team down one or up three. Recorded with `record_overtime_states_oracle.R <nflfastR> overtime_try_states` (nflfastR 7.0.0 `fd2334e9`). | 2026-12-15 |
| `overtime_calculator_oracle.csv` | `record_overtime_calculator_oracle.R <nflfastR>`: nflfastR's own `calculate_win_probability()` (7.0.0 `fd2334e9`) on every row of `overtime_wp_rows.parquet` with the published `wp` / `vegas_wp` dropped, once as captured (`r_wp` / `r_vegas_wp`; its possession number reads `fixed_drive`) and once without `fixed_drive` (`r_wp_drive` / `r_vegas_wp_drive`). | 2026-12-15 |
| `try_kickoff_games.parquet` | `tests/fixtures/nfl_ep_wp/record_try_kickoff_games.py`: `load_nfl_pbp([season])` for 2023 / 2024 / 2025, three whole regulation games per season picked greedily to cover every row kind nflfastR's PAT and kickoff fixes touch (two point tries, tries known only from a `(Pass formation)` / `(Kick formation)` no-play, defensive two point returns, kickoffs re-kicked after a no-play penalty, onside kicks, free kicks after a safety), plus `2024_19_WAS_TB` and `2025_01_CAR_JAX`, whose notes before a kickoff nflfastR scores as kickoffs (its `lead_ko`); 11 games, 1,897 rows, in nflverse's own row order. nflverse's own `wp` / `vegas_wp` / `wpa`, from nflfastR master (`fd2334e9`). | 2026-12-15 |
| `wp_fastrmodels.ubj` | `export_wp_fastrmodels.R`: nflfastR's naive WP booster (`fastrmodels::wp_model`, fastrmodels 2.1.0, saved with xgboost 3.2.1.1), test-only, so `tests/nfl/test_nfl_try_kickoff_wp.py` can compare the ported method with live nflverse with the model held fixed. | 2026-12-15 |
| `try_rows_2002_2005_2024.parquet` | `load_nfl_pbp([season])` for 2002 / 2005 / 2024, every week-1 try (`extra_point_attempt == 1 \| two_point_attempt == 1`; 87 / 70 / 75 rows) plus the 6 2024 kick tries nflverse types `extra_point` without the attempt flag, with the inputs of nflfastR's try value (`season`, `roof`, `yardline_100`, `down`, `play_type`) and nflverse's own `ep` / `extra_point_prob` / `two_point_conversion_prob`. Not 2003-2004, where nflverse types every try `no_play` and scores it with the EP model (`ep` near 4.9). | 2026-11-24 |
| `air_wp_rows.parquet` | `tests/fixtures/nfl_ep_wp/record_air_wp_rows.py`: `load_nfl_pbp([season])` for 2010 / 2013 / 2019 / 2024 / 2025 (one season per touchdown-conversion and kickoff-start regime), regulation pass attempts with `air_yards`, sorted by `game_id, play_id`: every 4th-down throw short of the line to gain, end-zone throw and throw with under 10 s left in the half (25 each, first by order) plus every 150th other pass; 975 rows. `receive_2h_ko` is derived on the full game. `record_air_wp_oracle.R` adds `nflfastr_air_wpa` / `nflfastr_yac_wpa` from nflfastR master's own `add_air_yac_wp_variables` (nflverse/nflfastR `7a00a7c3`) run with sdv-py's `wp_naive.ubj`, so the method is compared with the model held fixed. | 2026-12-13 |
| `air_wp_null_probes.parquet` | `record_air_wp_rows.py --probes`: 20 copies of four `air_wp_rows.parquet` rows (a 2nd-down throw, a first-half turnover on downs, an end-zone throw, a pass at the 4th-quarter gun), each with one input nulled or moved (`down`, `ydstogo`, `score_differential`, `qtr`, timeouts, `receive_2h_ko`, `season`, `wp`, a throw from behind its goal line, the half's gun, a turnover at the gun). `record_air_wp_oracle.R <nflfastR> <this file>` adds nflfastR master's air / YAC WPA (`7a00a7c3`, sdv-py's `wp_naive.ubj`); 5 rows are NA in R. | 2026-12-13 |

Capture recipe: `dev/kickoff_audit.py` in the sdv-py checkout that produced the
2026-09-01 audit (the [50] kickoff-constants item of the model-writeup
improvement program) writes both files as a side effect; the selection is
deterministic (sorted by `game_id, play_id`, every k-th row), so re-running it
on the same nflverse release reproduces the rows byte-for-byte.

Why these rows: kickoff rows are where `_apply_feature_substitution` rewrites
the EP/WP inputs (touchback yardline 80 / 75, down 1, ydstogo 10) — the one
place a kickoff-rule change (2024 dynamic kickoff: touchback to the 30, 2025:
to the 35) could silently desynchronize sdv-py from the nflverse oracle. Pass
rows are where `distance_to_sticks = air_yards - ydstogo` (the nflfastR sign)
feeds the CP model — the sign convention that bit once already. Overtime rows are
where nflfastR does not run the WP boosters at all: since #644 it values them with its
rule-aware overtime model (`R/helper_add_ot_wp.R`), ported in `sportsdataverse/nfl/_ot_wp.py`.

## `espn_opening_penalty_2006_2008.parquet` (ACC-0355)

The first three rows of the 10 games whose first row is a scrimmage play with a penalty in its text
and a null EPA in the `espn_nfl_pbp` release (sportsdataverse-data, read 2026-12-15): 3 games in 2006,
4 in 2007, 3 in 2008 (ESPN's feed has no opening-kickoff row for them). Columns: `calculate_epa`'s
required and optional inputs, `game_play_number`, `season`, and `EPA_before_fix`, which is
`calculate_epa`'s output on these rows before the fix (used to show the later rows do not move), and
`EPA_release`, the release's own `EPA` for the same rows (null on the 10 first rows).
