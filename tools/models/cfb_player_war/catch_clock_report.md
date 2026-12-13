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

Script: `tools/models/cfb_player_war/fit_catch_clock.py` (seed 20261213, 2,000 bootstrap reps, ~35 s).

## Proposal

| name | value | 95% CI | n | games |
|---|---|---|---|---|
| `CFB_PASS_TIME_ELAPSED` | **5.2546 s** | [5.2038, 5.3068] | 16,349 incompletions | 843 |

It replaces the NFL `_PASS_TIME_ELAPSED = 5.704673` (nflfastR `helper_add_ep_wp.R`) in the CFB
air-WP state. The NFL value is 0.45 s higher and lies outside the CFB CI.

Pin it in the cfbWAR tests (adjust the import to where the constant lands):

```python
assert cfb_player_war._CFB_PASS_TIME_ELAPSED == pytest.approx(5.2546, abs=1e-4)  # catch_clock_report.md
```

## Data and filter

ESPN CFB pbp release asset `espn_cfb_pbp/play_by_play_2026.parquet` (2025 as a robustness check).

- `season_type == "regular"`
- `pass_attempt`, not `sack`, not `int`, not `penalty_flag`
- `air_yards` not null (the air/yac window; 96% of 2026 attempts)
- `type.text == "Pass Incompletion"`
- the play's snap clock and the next snap clock are both parsed, in the same game and quarter
- run-off in [1, 15] s (15 s set a priori as a plausibility bound)

Counts for 2026: 51,889 window attempts; 19,327 incompletions; 17,130 with a same-quarter snap pair;
468 dropped at <= 0 s and 313 above 15 s; 16,349 kept.

## Method

Measure. Each ESPN play text opens with the stat crew's snap clock, `(MM:SS)`. After an incomplete
pass the clock stays stopped until the next snap. So this snap clock minus the next snap clock is the
clock run-off from snap to ball arrival. The next snap skips rows with no snap clock (timeouts, pre-snap
penalties). The raw ESPN game JSON carries the same fields (`text`, `clock.displayValue`, `wallclock`).
`wallclock` is real time, not game clock, so it is not used.

Estimate. The OLS line of run-off on `air_yards`, evaluated at the mean `air_yards` of all window
attempts (8.541, completions included). Incompletions skew deep (mean 12.593), and the constant is
applied to every pass, so the flat incompletion mean (5.4321) overstates it. CIs are percentile
intervals from a bootstrap that resamples games.

## Results

| 2026 | estimate | 95% CI |
|---|---|---|
| mean run-off | 5.4321 | [5.3845, 5.4819] |
| median | 5 | [5, 5] |
| 10% trimmed mean | 5.1878 | [5.1588, 5.3717] |
| intercept | 4.8804 | [4.8141, 4.9446] |
| slope (s per air yard) | 0.0438 | [0.0407, 0.0470] |
| **line at window mean air yards** | **5.2546** | [5.2038, 5.3068] |

Mean run-off by `air_yards` bin (2026; lower edge, n, mean): -5: 1,120, 4.714; 0: 3,155, 4.919;
5: 3,681, 5.163; 10: 2,747, 5.516; 15: 1,768, 5.692; 20: 1,261, 5.752; 25: 919, 5.953;
30+: 1,698, 6.516. The bin means rise steadily, so the line fits.

A slope helps: about 0.044 s per air yard, or 1.8 s between a screen and a 35-yard throw. Owner decision
5 asks for a constant, so the slope is reported, not proposed.

## Sensitivity and robustness

| variant | n | proposed value | 95% CI |
|---|---|---|---|
| 2026 primary | 16,349 | 5.2546 | [5.2038, 5.3068] |
| 2026, last 2 min of each half excluded | 13,908 | 5.2869 | [5.2332, 5.3429] |
| 2026, run-off cap 20 s | 16,470 | 5.3414 | [5.2853, 5.3972] |
| 2025 primary | 6,452 (333 games) | 5.3638 | [5.2840, 5.4465] |
| 2025, last 2 min excluded | 5,446 | 5.4028 | [5.3178, 5.4894] |

The 2026 and 2025 CIs overlap. 2025 has `air_yards` on fewer games (21,004 window attempts).
Excluding the hurry-up window moves the value by 0.03 s.

## Diagnostics

- `clock.displayValue` (the ESPN display clock) is a poor second source. On 13.8% of the 2026
  sample it is at or above the snap clock. It equals the snap-to-snap run-off on only 25.2% of plays.
  Its positive readings average 4.03 s. It is reported by the script but not used.
- Snap clocks are whole seconds. A difference of two truncated clocks is unbiased for elapsed time
  when the sub-second phase is uniform. The run-off also includes the clock operator's start and stop
  lag; the NFL constant has the same lag.

## Not verified

- How nflfastR derived 5.704673. Its source has the literal with no derivation, so the comparison is
  value to value, not method to method.
- The script was run on polars 2.2.0 only, not 2.0.
