<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [FBS replacement depth multiples (cfbWAR spec §4, owner decision 6)](#fbs-replacement-depth-multiples-cfbwar-spec-%C2%A74-owner-decision-6)
  - [Proposed](#proposed)
  - [Data](#data)
  - [Method](#method)
  - [NFL calibration (2021-2025)](#nfl-calibration-2021-2025)
  - [FBS derived depth per season (unrounded; coverage / team share)](#fbs-derived-depth-per-season-unrounded-coverage--team-share)
  - [Per-team profile: mean share of the team's total held by its k-th player (NFL / FBS)](#per-team-profile-mean-share-of-the-teams-total-held-by-its-k-th-player-nfl--fbs)
  - [Effect in FBS: nflWAR depth x n_teams vs the rounded draft x n_teams](#effect-in-fbs-nflwar-depth-x-n_teams-vs-the-rounded-draft-x-n_teams)
  - [Diagnostics and caveats](#diagnostics-and-caveats)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# FBS replacement depth multiples (cfbWAR spec §4, owner decision 6)

Script: `tools/models/cfb_player_war/derive_depth.py` (run 2026-12-13; ESPN pbp 2014-2024 downloaded on first run).
Run it with `.venv/Scripts/python.exe tools/models/cfb_player_war/derive_depth.py --data-dir <cache>`.

## Proposed

```python
REPLACEMENT_DEPTH = {"rb_targets": 3.0, "wr_targets": 4.55, "te_targets": 1.51, "rb_rushes": 3.57, "wr_te_rushes": 0.77}
```

This is what `cfb_player_war` ships. Each value is the median over FBS 2014-2026 of the unrounded derived
depth, kept as a float: the pool is cut at `round(depth * n_teams)`, with that season's FBS team count
(128-138, from the data). Rounding to integers (3/5/2/4/1, the first draft) misses the NFL shares this
derivation exists to carry over: WR targets 5.6% replacement share against the NFL's 7.9%, RB rushes 1.7%
against 3.5% (see the caveats). The effect tables below compare nflWAR's multiples with that rounded draft.

**Rerun on the module's own frames (2026-12-13).** The counts were redone with `cfb_player_war`'s
`_model_frames` row gates (FBS offense, scrimmage, no no-play penalty, roster skill position), 2014-2026.
The largest move in a median is TE targets -0.015 (WR targets -0.008; the other three 0). No change to the
shipped values.

**Rerun with `spring_regular` kept (2026-12-13).** `derive_depth.py` now keeps `spring_regular` as regular
season, as the module does. Of 2014-2026 only 2020 has such a game (one), which adds a 128th FBS team. The
2020 rows below are from that rerun: every 2020 depth moves by 0.01-0.02, the coverage medians and the
shipped values do not move, and the team-share medians move by 0.01 (TE 1.34 to 1.33, WR+TE rushes 0.85 to
0.84).

**Derivation.** nflWAR's multiples (RB 3, WR 4, TE 2 by targets; RB 3 by rushes; WR+TE 1 by rushes,
times 32) were translated into a usage meaning, and the same meaning was applied to FBS. Over NFL
2021-2025, using `nfl_player_war`'s own `_positions_frame` and `_model_frames`, the top `depth x 32`
players by the stat hold, on average, 95.7% of RB targets, 92.1% of WR targets, 90.2% of TE targets,
96.5% of RB rushes and 68.3% of WR+TE rushes. This is the coverage `p`. No single `p` reproduces all
five multiples: receiving sits at 0.90-0.96, and WR+TE rushing at 0.68. So each key carries its own `p`,
calibrated so that it reproduces nflWAR exactly in the NFL. For each FBS season (ESPN pbp, regular
season, FBS offenses, roster positions), the depth is the smallest player count whose cumulative usage
reaches `p`, divided by the FBS team count. The medians are RB targets 3.00, WR targets 4.55, TE
targets 1.51, RB rushes 3.57 and WR+TE rushes 0.77. Rounded, these give 3/5/2/4/1. The FBS changes
from nflWAR are one more WR and one more RB rusher per team: FBS teams spread targets across more WRs
and carries across more backs (see the per-team profile below).

## Data

- **NFL**: nflverse pbp and rosters 2021-2025 through `load_nfl_pbp` / `load_nfl_rosters`. The frames
  come from `nfl_player_war._model_frames` (REG, nflWAR's play filter), and positions are the
  most-listed skill position. There are 32 teams in every season (asserted).
- **FBS**: ESPN `espn_cfb_pbp/play_by_play_<y>.parquet` 2014-2026. Plays are `season_type` in
  `("regular", "spring_regular")`, `scrimmage_play`, and not `penalty_no_play`. The offense (`pos_team_id`) must be in that
  season's FBS set: the `home_id`/`away_id` whose `home_division`/`away_division == "fbs"` in
  `load_cfb_schedule`. A target is `pass_attempt & !sack` with a `receiver_player_id`. A rush is
  `rush & !sack` with a `rusher_player_id`. The position is the skill position (QB/RB/FB/WR/TE) the
  athlete is listed at most often in `load_cfb_rosters`, inner-joined on `athlete_id`. Join keys are
  Int64 on both sides (asserted).
- Team counts per season come from the data: 128 (2014-16), 130 (2017-19), 128 (2020), 130 (2021),
  131, 133, 134, 136, and 138 (2026).

## Method

Usage is counted per player-season, with RB = RB+FB, and WR+TE pooled for rushes, as in nflWAR's
`_replacement`. There are two rules, each calibrated in the NFL and applied in FBS:

1. **Coverage (primary).** Rank the players by raw count, as nflWAR does. `p` = the share of the
   position's total held by the top `depth x 32`. FBS depth = (smallest k whose top k reach `p`) /
   `n_teams`.
2. **Team share (check).** `c` = the share of his team's targets (or rushes) held by the player ranked
   `depth x 32` by that share. FBS depth = (count of players with share >= `c`) / `n_teams`.

Coverage is primary because it ranks the way the module ranks (raw counts, league-wide). It also fixes
the replacement pool's share of plays, which is the quantity that sets the size of the replacement
intercept.

## NFL calibration (2021-2025)

| key | nflWAR depth | coverage p, mean (min-max) | team share c, mean (min-max) | NFL usage cutoff (n at the cut) |
|---|---|---|---|---|
| rb_targets | 3 | 0.957 (0.939-0.974) | 0.0117 (0.0085-0.0142) | 4-8 targets |
| wr_targets | 4 | 0.921 (0.909-0.934) | 0.0400 (0.0366-0.0432) | 22-23 targets |
| te_targets | 2 | 0.902 (0.887-0.914) | 0.0312 (0.0289-0.0369) | 15-19 targets |
| rb_rushes | 3 | 0.965 (0.955-0.973) | 0.0462 (0.0368-0.0595) | 17-28 rushes |
| wr_te_rushes | 1 | 0.683 (0.665-0.715) | 0.0110 (0.0098-0.0120) | 4-5 rushes |

## FBS derived depth per season (unrounded; coverage / team share)

| season | n_teams | rb_targets | wr_targets | te_targets | rb_rushes | wr_te_rushes |
|---|---|---|---|---|---|---|
| 2014 | 128 | 3.20 / 3.16 | 4.62 / 4.93 | 1.27 / 1.05 | 3.52 / 3.34 | 0.60 / 0.91 |
| 2015 | 128 | 3.19 / 3.10 | 4.45 / 4.57 | 1.34 / 1.24 | 3.54 / 3.28 | 0.56 / 0.84 |
| 2016 | 128 | 3.02 / 2.80 | 4.52 / 4.66 | 1.29 / 1.09 | 3.45 / 3.27 | 0.65 / 0.92 |
| 2017 | 130 | 3.07 / 2.96 | 4.67 / 4.88 | 1.40 / 1.12 | 3.58 / 3.38 | 0.79 / 0.85 |
| 2018 | 130 | 3.05 / 2.91 | 4.54 / 4.73 | 1.51 / 1.16 | 3.63 / 3.41 | 0.68 / 0.87 |
| 2019 | 130 | 2.95 / 2.81 | 4.68 / 4.93 | 1.50 / 1.26 | 3.57 / 3.22 | 0.59 / 1.02 |
| 2020 | 128 | 2.73 / 2.85 | 4.30 / 4.57 | 1.46 / 1.33 | 3.35 / 3.34 | 0.63 / 0.84 |
| 2021 | 130 | 2.98 / 2.98 | 4.67 / 4.75 | 1.65 / 1.42 | 3.57 / 3.34 | 0.77 / 0.71 |
| 2022 | 131 | 2.99 / 3.06 | 4.55 / 4.60 | 1.79 / 1.58 | 3.52 / 3.33 | 0.77 / 0.78 |
| 2023 | 133 | 3.02 / 2.99 | 4.51 / 4.68 | 1.80 / 1.63 | 3.60 / 3.35 | 0.83 / 0.62 |
| 2024 | 134 | 2.95 / 2.85 | 4.44 / 4.46 | 1.73 / 1.60 | 3.62 / 3.29 | 0.90 / 0.84 |
| 2025 | 136 | 2.94 / 2.83 | 4.70 / 4.74 | 1.93 / 1.71 | 3.57 / 3.32 | 0.77 / 0.82 |
| 2026 | 138 | 3.00 / 2.86 | 4.65 / 4.60 | 2.12 / 1.74 | 3.65 / 3.36 | 0.93 / 0.89 |
| **median** | | **3.00 / 2.91** | **4.55 / 4.68** | **1.51 / 1.33** | **3.57 / 3.34** | **0.77 / 0.84** |

Stability: RB targets, WR targets and RB rushes vary by at most ±0.25 across seasons, and the 2020
COVID season is the low point. TE targets trend up, from 1.27 (2014) to 2.12 (2026), and WR+TE rushes
from 0.60 to 0.93. One fixed multiple therefore sits under the recent seasons' meaning for TE and over
the early seasons'.

## Per-team profile: mean share of the team's total held by its k-th player (NFL / FBS)

| key | k=1 | k=2 | k=3 | k=4 | k=5 | k=6 |
|---|---|---|---|---|---|---|
| rb_targets | 0.102 / 0.082 | 0.051 / 0.040 | 0.020 / 0.020 | 0.008 / 0.008 | 0.004 / 0.003 | 0.001 / 0.001 |
| wr_targets | 0.230 / 0.243 | 0.149 / 0.168 | 0.097 / 0.118 | 0.058 / 0.074 | 0.032 / 0.045 | 0.016 / 0.027 |
| te_targets | 0.140 / 0.093 | 0.052 / 0.033 | 0.021 / 0.011 | 0.006 / 0.003 | 0.001 / 0.001 | 0.000 / 0.000 |
| rb_rushes | 0.491 / 0.388 | 0.221 / 0.201 | 0.080 / 0.100 | 0.029 / 0.044 | 0.012 / 0.016 | 0.003 / 0.004 |
| wr_te_rushes | 0.021 / 0.024 | 0.008 / 0.008 | 0.004 / 0.003 | 0.002 / 0.001 | 0.001 / 0.001 | 0.000 / 0.000 |

FBS WR3-WR6 and RB3-RB5 carry more of their team's usage than their NFL counterparts. FBS TEs carry less.

## Effect in FBS: nflWAR depth x n_teams vs the rounded draft x n_teams

Each cell is cut / usage cutoff (n of the cut-th player) / replacement pool (players with n > 0 past the
cut) / replacement share of the position's plays. RB targets, TE targets and WR+TE rushes are unchanged
(same multiple).

| season | key | nflWAR multiple | rounded draft |
|---|---|---|---|
| 2014 | wr_targets | 512 / 22 / 520 / 0.125 | 640 / 12 / 392 / 0.057 |
| 2014 | rb_rushes | 384 / 27 / 282 / 0.070 | 512 / 10 / 154 / 0.015 |
| 2014 | te_targets | 256 / 2 / 62 / 0.016 | same |
| 2014 | wr_te_rushes | 128 / 4 / 256 / 0.196 | same |
| 2020 | wr_targets | 512 / 12 / 441 / 0.099 | 640 / 6 / 313 / 0.044 |
| 2020 | rb_rushes | 384 / 17 / 236 / 0.059 | 512 / 5 / 108 / 0.010 |
| 2020 | te_targets | 256 / 2 / 92 / 0.031 | same |
| 2023 | wr_targets | 532 / 17 / 539 / 0.116 | 665 / 8 / 406 / 0.053 |
| 2023 | rb_rushes | 399 / 25 / 332 / 0.073 | 532 / 9 / 199 / 0.019 |
| 2023 | te_targets | 266 / 5 / 178 / 0.072 | same |
| 2023 | wr_te_rushes | 133 / 3 / 279 / 0.267 | same |
| 2026 | wr_targets | 552 / 19 / 623 / 0.123 | 690 / 11 / 485 / 0.061 |
| 2026 | rb_rushes | 414 / 27 / 346 / 0.077 | 552 / 9 / 208 / 0.022 |
| 2026 | te_targets | 276 / 9 / 264 / 0.115 | same |
| 2026 | rb_targets | 414 / 3 / 160 / 0.042 | same |

Mean over 2014-2026, replacement pool and share of plays (nflWAR multiple → rounded draft):

| key | pool | replacement share | NFL replacement share (2021-25 mean) |
|---|---|---|---|
| rb_targets | 153 → 153 | 0.043 → 0.043 | 0.043 |
| wr_targets | 544 → 413 | 0.118 → 0.056 | 0.079 |
| te_targets | 136 → 136 | 0.049 → 0.049 | 0.098 |
| rb_rushes | 307 → 175 | 0.070 → 0.017 | 0.035 |
| wr_te_rushes | 277 → 277 | 0.236 → 0.236 | 0.317 |

The script prints the full 13-season x 5-key effect table.

## Diagnostics and caveats

- **Rounding was the one judgment.** The unrounded medians are WR 4.55, RB rushes 3.57 and TE 1.51,
  each within 0.07 of a .5 boundary. Rounding moves the FBS replacement share off the NFL's: WR 5.6%
  vs the NFL's 7.9% (4 would give 11.8%), and RB rushes 1.7% vs 3.5% (3 would give 7.0%). To match the
  NFL meaning, the module takes the float depths and cuts at `round(depth * n_teams)` (shipped).
- **The two rules disagree after rounding on two keys.** Team share gives TE 1.33 (rounds to 1) and RB
  rushes 3.34 (rounds to 3), where coverage gives 2 and 4. They agree on RB targets (3), WR targets (5)
  and WR+TE rushes (1).
- **NFL calibration drift.** RB-target coverage rises from 0.939 (2021) to 0.974 (2025): fewer
  backs get targets. The NFL means pool 2021-2025 only, while nflWAR's multiples were set on 2009-2017.
- **FBS frames are this script's, not `cfb_player_war`'s.** It counts targets and rushes with a known
  roster skill position. The recount on the module's `_model_frames` (above) moved no median by more
  than 0.015.
- Players with no roster skill position drop out, as in nflWAR (the spec cites 98.6-100% resolve from
  2014). The pool counts only players with n > 0. nflWAR's pool also includes zero-count players from
  the full-join tables.
