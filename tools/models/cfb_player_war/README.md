<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [cfbWAR fitting tools](#cfbwar-fitting-tools)
  - [Model card](#model-card)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# cfbWAR fitting tools

Scripts and reports behind the constants in `sportsdataverse/cfb/cfb_player_war.py`.

- [naive_wpa_report.md](naive_wpa_report.md) (`check_naive_wpa.py`): the naive chained WPA the models fit on,
  and the touchdown valued before its try.
- [depth_report.md](depth_report.md) (`derive_depth.py`): `REPLACEMENT_SHARE` and the per-season replacement
  depth.
- [catch_clock_report.md](catch_clock_report.md) (`fit_catch_clock.py`): `_CFB_PASS_TIME_ELAPSED`, the clock at
  the catch for the air / yards-after-catch split.

## Model card

**What it rates.** FBS offensive players by the nflWAR method (varying-intercept REML models of WPA, wins above
a replacement level) on ESPN play-by-play with naive chained WPA. One model set per season, by the data it
supports: `split` from 2026, `pass` for 2014-2025, `qb` (QBs only) for 2004-2013.

**QBs come from the one pass model in every season.** In `split` the package fits the air, yards-after-catch, QB-rush and
other-rush models, then the pass and QB-rush models again on the `pass` frame (6 fits;
`cfb_player_war._QBS_FROM_PASS_MODEL`, core field `PlayerWarSpec.qbs_only`). Receivers, RBs and TEs take
`pass_war = air_war + yac_war`; QBs take `pass_ipa` / `pass_war` from the pass model, measured against that model's
replacement-QB intercept, and their `air_*` / `yac_*` are null. Rushing is unchanged; `war = pass_war + rush_war`.

**Why the split QB fit was rejected (owner decision, option A, 2026-12-13).** The replacement QB pool (under
10% of every team's QB plays) is mostly backups in garbage time, with play leverage 0.05 against 0.15 for
starters. In the air model, whose mean response is negative, the low-leverage replacement plays sit near zero,
so starters fall below them.

| 2026 full season, point estimate | QB WAR | skill WAR |
|---|---:|---:|
| split, QBs from the air + YAC models (rejected; before the touchdown fixes) | -115.5 | 262.8 |
| split, QBs from the pass model (ships) | 49.2 | 256.4 |
| `model_set="pass"` | 49.2 | 268.1 |

The rejected split QB WAR correlates 0.43 with the `pass` run's (Pearson; Spearman 0.17; 424 QBs). The shipped
split QB rows equal the `pass` run's (425 QBs, largest WAR difference 0): the QB fit uses the `pass` frame, its
replacement depth and pools. The split frame itself has 593 fewer passes (49,068 against 49,661): it keeps only
targeted passes with air yards and a direction, and the dropped ones are mostly completions without air yards
(their completion is never null). Skill rows are identical with and without the switch.

**Untested option B.** Fit the split models on competitive plays only (naive WP between 5% and 95% at the
snap), so the replacement QBs are measured on the same kind of play as starters. Not run; a research option.

**Cost.** The QBs' pass and QB-rush fits on the `pass` frame took 39.3 s (37.8 + 1.5) of the 136.1 s 2026
split run (49,661 plays, 1,836 levels; peak 1,257 MB). The bootstrap fits them again on every resample.
