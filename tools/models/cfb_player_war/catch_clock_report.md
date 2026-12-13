<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [CFB catch-state clock constant (cfbWAR owner decision 5)](#cfb-catch-state-clock-constant-cfbwar-owner-decision-5)
  - [Proposal](#proposal)
  - [Data and filter](#data-and-filter)
  - [Method](#method)
  - [Results](#results)
  - [Sensitivity and robustness](#sensitivity-and-robustness)
  - [Diagnostics](#diagnostics)
  - [Not verified](#not-verified)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# CFB catch-state clock constant (cfbWAR owner decision 5)

Script: `tools/models/cfb_player_war/fit_catch_clock.py` (seed 20261213, 2,000 bootstrap reps, ~32 s).

## Proposal

| name | value | 95% CI | n | games |
|---|---|---|---|---|
| `_CFB_PASS_TIME_ELAPSED` | **5.0972 s** | [5.0422, 5.1531] | 16,314 incompletions | 843 |

It replaces the NFL `_PASS_TIME_ELAPSED = 5.704673` (nflfastR `helper_add_ep_wp.R`) in the CFB
air-WP state. The NFL value is 0.61 s higher. It is outside the CFB CI only under the 15 s cap: with
no cap the CFB value is 5.7068 [5.5286, 5.9184], which contains it (see the sensitivity table).

`cfb_player_war` pins it in `tests/cfb/test_cfb_player_war.py`.

## Data and filter

ESPN CFB pbp release asset `espn_cfb_pbp/play_by_play_2026.parquet` (2025 as a robustness check).

- `season_type == "regular"`
- `pass_attempt`, not `sack`, not `int`, not `penalty_flag`
- `air_yards` not null (the air/yac window; 96% of 2026 attempts)
- `type.text == "Pass Incompletion"`
- the play's snap clock and the next snap clock are both parsed, in the same game and quarter, in
  `game_play_number` order (an earlier version keyed on `sequenceNumber`, which repeats within a game in
  9,612 2026 rows and duplicated plays in the join)
- run-off in [1, 15] s

The 15 s cap is physical: no pass lasts 15 s from snap to dead ball, so a longer run-off is clock-keeping
(a late stop, a missed start), not the play.

Counts for 2026: 51,750 window attempts; 19,258 incompletions; 17,057 with a same-quarter snap pair;
435 dropped at <= 0 s and 308 above 15 s; 16,314 kept.

## Method

Measure. Each ESPN play text opens with the stat crew's snap clock, `(MM:SS)`. After an incomplete
pass the clock stays stopped until the next snap. So this snap clock minus the next snap clock is the
clock run-off from snap to ball arrival. The next snap skips rows with no snap clock (timeouts, pre-snap
penalties). The raw ESPN game JSON carries the same fields (`text`, `clock.displayValue`, `wallclock`).
`wallclock` is real time, not game clock, so it is not used.

Estimate. The OLS line of run-off on `air_yards`, evaluated at the mean `air_yards` of the window's
completions with non-zero yards after the catch (5.011, n = 24,369). Those are the only passes whose WPA
the constant moves: an incompletion's air WPA is its whole WPA, and a zero-YAC catch is all air. CIs are
percentile intervals from a bootstrap that resamples games.

## Results

| 2026 | estimate | 95% CI |
|---|---|---|
| mean run-off | 5.4298 | [5.3817, 5.4802] |
| median | 5 | [5, 5] |
| 10% trimmed mean (by cumulative weight, exactly 10% per tail) | 5.2350 | [5.1924, 5.2802] |
| intercept | 4.8775 | [4.8118, 4.9424] |
| slope (s per air yard) | 0.0439 | [0.0408, 0.0471] |
| **line at the non-zero-YAC completions' mean air yards** | **5.0972** | [5.0422, 5.1531] |

Mean run-off by `air_yards` bin (2026; lower edge, n, mean): -5: 1,119, 4.722; 0: 3,146, 4.908;
5: 3,671, 5.163; 10: 2,742, 5.512; 15: 1,765, 5.695; 20: 1,260, 5.748; 25: 916, 5.954;
30+: 1,695, 6.513. The bin means rise steadily, so the line fits.

A slope helps: about 0.044 s per air yard, or 1.8 s between a screen and a 35-yard throw. Owner decision
5 asks for a constant, so the slope is reported, not proposed.

## Sensitivity and robustness

Run-off cap (line at the evaluation point with its 95% CI, and the median):

| cap | 2026 n | 2026 line | 2026 median | 2025 n | 2025 line | 2025 median |
|---|---|---|---|---|---|---|
| 15 s (shipped) | 16,314 | 5.0972 [5.0422, 5.1531] | 5 | 6,446 | 5.1844 [5.0963, 5.2775] | 5 |
| 20 s | 16,433 | 5.1825 [5.1223, 5.2430] | 5 | 6,511 | 5.3178 [5.2172, 5.4304] | 5 |
| 30 s | 16,524 | 5.2851 [5.2163, 5.3504] | 5 | 6,566 | 5.4868 [5.3665, 5.6169] | 5 |
| 60 s | 16,595 | 5.4607 [5.3744, 5.5470] | 5 | 6,591 | 5.6217 [5.4808, 5.7873] | 5 |
| none | 16,622 | 5.7068 [5.5286, 5.9184] | 5 | 6,593 | 5.6666 [5.5063, 5.8461] | 5 |

The median is 5 s under every cap. The line moves with the cap because the 308 run-offs above 15 s are
long (they pull the mean, not the median).

| variant | n | value | 95% CI |
|---|---|---|---|
| 2026, last 2 min of each half excluded | 13,884 | 5.1314 | [5.0714, 5.1914] |
| 2025 primary | 6,446 (333 games) | 5.1844 | [5.0963, 5.2775] |
| 2025, last 2 min excluded | 5,441 | 5.2206 | [5.1279, 5.3126] |

The 2026 and 2025 CIs overlap. 2025 has `air_yards` on fewer games (20,914 window attempts).
Excluding the hurry-up window moves the value by 0.03 s.

## Diagnostics

- `clock.displayValue` (the ESPN display clock) is a poor second source. On 13.7% of the 2026
  sample it is at or above the snap clock. It equals the snap-to-snap run-off on only 25.2% of plays.
  Its positive readings average 4.03 s. It is reported by the script but not used.
- Snap clocks are whole seconds. A difference of two truncated clocks is unbiased for elapsed time
  when the sub-second phase is uniform. The run-off also includes the clock operator's start and stop
  lag; the NFL constant has the same lag.

## Not verified

- How nflfastR derived 5.704673. Its source has the literal with no derivation, so the comparison is
  value to value, not method to method.
- The script was run on polars 2.2.0 only, not 2.0.
