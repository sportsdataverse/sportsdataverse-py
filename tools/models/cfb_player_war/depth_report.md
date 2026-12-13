<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [FBS replacement depth (cfbWAR spec §4, owner decision 6)](#fbs-replacement-depth-cfbwar-spec-%C2%A74-owner-decision-6)
  - [What ships: per-season usage coverage](#what-ships-per-season-usage-coverage)
  - [NFL calibration (2021-2025)](#nfl-calibration-2021-2025)
  - [FBS shipped depth per season](#fbs-shipped-depth-per-season)
  - [Data](#data)
  - [Check rule: depth at the NFL team-share cutoff (reported, not shipped)](#check-rule-depth-at-the-nfl-team-share-cutoff-reported-not-shipped)
  - [Per-team profile: mean share of the team's total held by its k-th player (NFL / FBS)](#per-team-profile-mean-share-of-the-teams-total-held-by-its-k-th-player-nfl--fbs)
  - [Diagnostics and caveats](#diagnostics-and-caveats)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# FBS replacement depth (cfbWAR spec §4, owner decision 6)

Script: `tools/models/cfb_player_war/derive_depth.py` (run 2026-12-13, 40 s on cached data). Run it with
`.venv/Scripts/python.exe -X utf8 tools/models/cfb_player_war/derive_depth.py --data-dir <cache>`.

## What ships: per-season usage coverage

`cfb_player_war` sets each season's replacement depth from a fixed coverage rule, on that season's own model
frames. Per pool, the players above replacement are the fewest, ranked as nflWAR ranks them (count, then
table order), whose targets or rushes reach a share `p`; the rest are replacement level. `p` is what nflWAR's
own depth covers in the NFL, the mean over 2021-2025 (table below), pinned in
`cfb_player_war.REPLACEMENT_SHARE`:

```python
REPLACEMENT_SHARE = {"rb_targets": 0.957, "wr_targets": 0.921, "te_targets": 0.902, "rb_rushes": 0.965,
                     "wr_te_rushes": 0.683, "rec_targets": 0.935}
```

The depth (cut / `n_teams`) is computed in the adapter (`_coverage_depth`), passed to the shared core as that
season's `PlayerWarSpec.depth`, and logged at INFO. The bootstrap holds the full-season depth. The core is
unchanged, so `nfl_player_war` (integer depths) is untouched. The script asserts that `REPLACEMENT_SHARE`
equals the NFL means to 3 dp, and prints each FBS season's depth by running `cfb_player_war`'s own steps
(`_prepare`, `_model_frames`, `_coverage_depth`): the tables below are what ships.

This replaces the earlier fixed float depths (the 2014-2026 medians of the same per-season numbers). A fixed
depth carries the NFL usage share only in a median season. The per-season rule carries it every season:
each pool's replacement share of the usage is within 0.003 of the NFL's in every season (last table).

`rec_targets` is the `qb` seasons' (2004-2013) one receiver pool: every targeted receiver, any position. Its
NFL calibration counts all targets at 3 + 4 + 2 = 9 x 32 receivers.

## NFL calibration (2021-2025)

`p` = share of the pool's league total held by the top `depth x 32` players by count; `c` = the team share of
the player ranked `depth x 32` by team share (the check rule below).

| key | nflWAR depth | p mean (min-max) | c mean (min-max) |
|---|---|---|---|
| rb_targets | 3 | 0.957 (0.939-0.974) | 0.0117 (0.0085-0.0142) |
| wr_targets | 4 | 0.921 (0.909-0.934) | 0.0400 (0.0366-0.0432) |
| te_targets | 2 | 0.902 (0.887-0.914) | 0.0312 (0.0289-0.0369) |
| rb_rushes | 3 | 0.965 (0.955-0.973) | 0.0462 (0.0368-0.0595) |
| wr_te_rushes | 1 | 0.683 (0.665-0.715) | 0.0110 (0.0098-0.0120) |
| rec_targets | 9 | 0.935 (0.926-0.943) | 0.0269 (0.0241-0.0287) |

## FBS shipped depth per season

Each cell: depth (cut / `n_teams`) / cut / replacement pool (players) / the pool's share of the usage.

| season | model set | n_teams | rb_targets | wr_targets | te_targets | rb_rushes | wr_te_rushes |
|---|---|---|---|---|---|---|---|
| 2014 | pass | 128 | 3.19 / 408 / 299 / 0.042 | 4.57 / 585 / 453 / 0.079 | 1.25 / 160 / 158 / 0.097 | 3.52 / 450 / 257 / 0.035 | 0.61 / 78 / 1278 / 0.315 |
| 2015 | pass | 128 | 3.17 / 406 / 309 / 0.043 | 4.44 / 568 / 455 / 0.079 | 1.34 / 172 / 161 / 0.098 | 3.53 / 452 / 263 / 0.035 | 0.56 / 72 / 1284 / 0.314 |
| 2016 | pass | 128 | 3.01 / 385 / 314 / 0.043 | 4.52 / 578 / 467 / 0.079 | 1.28 / 164 / 164 / 0.098 | 3.44 / 440 / 259 / 0.035 | 0.65 / 83 / 1290 / 0.317 |
| 2017 | pass | 130 | 3.05 / 397 / 311 / 0.043 | 4.66 / 606 / 457 / 0.079 | 1.40 / 182 / 159 / 0.098 | 3.58 / 465 / 243 / 0.035 | 0.80 / 104 / 1300 / 0.316 |
| 2018 | pass | 130 | 3.02 / 392 / 359 / 0.043 | 4.50 / 585 / 485 / 0.079 | 1.50 / 195 / 180 / 0.097 | 3.62 / 471 / 280 / 0.035 | 0.68 / 88 / 1357 / 0.316 |
| 2019 | pass | 130 | 2.94 / 382 / 341 / 0.043 | 4.66 / 606 / 488 / 0.079 | 1.50 / 195 / 190 / 0.098 | 3.56 / 463 / 260 / 0.035 | 0.59 / 77 / 1402 / 0.315 |
| 2020 | pass | 128 | 2.72 / 348 / 294 / 0.042 | 4.30 / 550 / 413 / 0.079 | 1.45 / 186 / 164 / 0.098 | 3.35 / 429 / 213 / 0.035 | 0.63 / 81 / 1232 / 0.316 |
| 2021 | pass | 130 | 2.98 / 387 / 335 / 0.043 | 4.65 / 605 / 495 / 0.079 | 1.65 / 214 / 188 / 0.097 | 3.55 / 462 / 260 / 0.035 | 0.78 / 101 / 1401 / 0.315 |
| 2022 | pass | 131 | 2.97 / 389 / 316 / 0.043 | 4.53 / 594 / 504 / 0.079 | 1.79 / 235 / 200 / 0.097 | 3.51 / 460 / 245 / 0.035 | 0.78 / 102 / 1431 / 0.316 |
| 2023 | pass | 133 | 3.02 / 401 / 341 / 0.042 | 4.50 / 598 / 486 / 0.079 | 1.81 / 241 / 204 / 0.097 | 3.59 / 478 / 264 / 0.035 | 0.83 / 111 / 1418 / 0.317 |
| 2024 | pass | 134 | 2.95 / 395 / 347 / 0.043 | 4.43 / 594 / 495 / 0.079 | 1.72 / 230 / 212 / 0.098 | 3.61 / 484 / 258 / 0.035 | 0.90 / 120 / 1411 / 0.317 |
| 2025 | pass | 136 | 2.93 / 399 / 347 / 0.043 | 4.69 / 638 / 560 / 0.079 | 1.93 / 263 / 241 / 0.098 | 3.57 / 485 / 261 / 0.035 | 0.78 / 106 / 1596 / 0.315 |
| 2026 | split | 138 | 3.00 / 414 / 355 / 0.043 | 4.64 / 641 / 548 / 0.079 | 2.12 / 292 / 248 / 0.098 | 3.64 / 503 / 266 / 0.035 | 0.93 / 129 / 1600 / 0.315 |

`qb` seasons in the local cache (the script reports a `qb` season only when its pbp is already downloaded):

| season | model set | n_teams | rec_targets |
|---|---|---|---|
| 2004 | qb | 118 | 6.77 / 799 / 515 / 0.065 |
| 2008 | qb | 120 | 8.43 / 1012 / 733 / 0.065 |
| 2010 | qb | 120 | 8.35 / 1002 / 756 / 0.065 |

Replacement share of the usage, NFL against FBS shipped (every season above):

| key | NFL replacement share of usage (1 - p, mean) | FBS shipped, min-max |
|---|---|---|
| rb_targets | 0.043 | 0.042-0.043 |
| wr_targets | 0.079 | 0.079-0.079 |
| te_targets | 0.098 | 0.097-0.098 |
| rb_rushes | 0.035 | 0.035-0.035 |
| wr_te_rushes | 0.317 | 0.314-0.317 |
| rec_targets | 0.065 | 0.065-0.065 |

## Data

- **NFL**: nflverse pbp and rosters 2021-2025 through `load_nfl_pbp` / `load_nfl_rosters`. The frames
  come from `nfl_player_war._model_frames` (REG, nflWAR's play filter), and positions are the
  most-listed skill position. There are 32 teams in every season (asserted).
- **FBS shipped tables**: ESPN `espn_cfb_pbp/play_by_play_<y>.parquet`, through `cfb_player_war`'s
  `_prepare` (regular season incl. `spring_regular`, FBS offenses from the schedule) and `_model_frames`
  (scrimmage, not a no-play penalty, roster skill position; `qb` seasons infer QBs from usage), with the
  season's model set (`_supported`). `n_teams` is the FBS offenses in the frames: 128 (2014-16), 130
  (2017-19), 128 (2020, one `spring_regular` game), 130 (2021), 131, 133, 134, 136 and 138 (2026).
- **Check rule and profile**: this script's own FBS frames (`fbs_usage`: targets `pass_attempt & !sack`,
  rushes `rush & !sack`, roster skill position, Int64 join keys asserted).

## Check rule: depth at the NFL team-share cutoff (reported, not shipped)

FBS depth = (players whose share of their team's targets or rushes is at least the NFL's `c`) / `n_teams`.

| season | n_teams | rb_targets | wr_targets | te_targets | rb_rushes | wr_te_rushes |
|---|---|---|---|---|---|---|
| 2014 | 128 | 3.16 | 4.93 | 1.05 | 3.34 | 0.91 |
| 2015 | 128 | 3.10 | 4.57 | 1.24 | 3.28 | 0.84 |
| 2016 | 128 | 2.80 | 4.66 | 1.09 | 3.27 | 0.92 |
| 2017 | 130 | 2.96 | 4.88 | 1.12 | 3.38 | 0.85 |
| 2018 | 130 | 2.91 | 4.73 | 1.16 | 3.41 | 0.87 |
| 2019 | 130 | 2.81 | 4.93 | 1.26 | 3.22 | 1.02 |
| 2020 | 128 | 2.85 | 4.57 | 1.33 | 3.34 | 0.84 |
| 2021 | 130 | 2.98 | 4.75 | 1.42 | 3.34 | 0.71 |
| 2022 | 131 | 3.06 | 4.60 | 1.58 | 3.33 | 0.78 |
| 2023 | 133 | 2.99 | 4.68 | 1.63 | 3.35 | 0.62 |
| 2024 | 134 | 2.85 | 4.46 | 1.60 | 3.29 | 0.84 |
| 2025 | 136 | 2.83 | 4.74 | 1.71 | 3.32 | 0.82 |
| 2026 | 138 | 2.86 | 4.60 | 1.74 | 3.36 | 0.89 |

## Per-team profile: mean share of the team's total held by its k-th player (NFL / FBS)

| key | k=1 | k=2 | k=3 | k=4 | k=5 | k=6 |
|---|---|---|---|---|---|---|
| rb_targets | 0.102 / 0.082 | 0.051 / 0.040 | 0.020 / 0.020 | 0.008 / 0.008 | 0.004 / 0.003 | 0.001 / 0.001 |
| wr_targets | 0.230 / 0.243 | 0.149 / 0.168 | 0.097 / 0.118 | 0.058 / 0.074 | 0.032 / 0.045 | 0.016 / 0.027 |
| te_targets | 0.140 / 0.093 | 0.052 / 0.033 | 0.021 / 0.011 | 0.006 / 0.003 | 0.001 / 0.001 | 0.000 / 0.000 |
| rb_rushes | 0.491 / 0.388 | 0.221 / 0.201 | 0.080 / 0.100 | 0.029 / 0.044 | 0.012 / 0.016 | 0.003 / 0.004 |
| wr_te_rushes | 0.021 / 0.024 | 0.008 / 0.008 | 0.004 / 0.003 | 0.002 / 0.001 | 0.001 / 0.001 | 0.000 / 0.000 |

FBS teams spread targets across more WRs and carries across more backs than NFL teams, so the same share
reaches deeper: 4.30-4.69 WRs and 3.35-3.64 RB rushers per team (shipped) against nflWAR's 4 and 3.

## Diagnostics and caveats

- **The two rules disagree on TE targets and RB rushes.** Team share gives TE 1.05-1.74 and RB rushes
  3.22-3.41, where coverage gives 1.25-2.12 and 3.35-3.64. Coverage ships because it ranks as the module
  ranks (raw counts, league-wide) and fixes the replacement pool's share of the usage, the quantity that
  sets the size of the replacement intercept.
- **TE depth rises over time** (1.25 in 2014 to 2.12 in 2026): more TEs share targets. The per-season rule
  follows it; a fixed depth would not.
- **NFL calibration drift.** RB-target coverage rises from 0.939 (2021) to 0.974 (2025): fewer backs get
  targets. The NFL means pool 2021-2025 only, while nflWAR's multiples were set on 2009-2017.
- The shipped tables count every player in the core's position tables, including zero-count players from
  the full joins, as nflWAR does; the check rule and profile count only players with n > 0.
