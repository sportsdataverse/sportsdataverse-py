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

**QBs come from the one pass model in every season.** In `split` the package fits the air, yards-after-catch,
pass, QB-rush and other-rush models (5 fits; `PlayerWarSpec.qbs_from_pass_model`). Receivers, RBs and TEs take
`pass_war = air_war + yac_war`; QBs take `pass_ipa` / `pass_war` from the pass model, measured against that model's
replacement-QB intercept, and their `air_*` / `yac_*` are null. Rushing is unchanged; `war = pass_war + rush_war`.

**Why the split QB fit was rejected (owner decision, option A, 2026-12-13).** The replacement QB pool (under
10% of every team's QB plays) is mostly backups in garbage time, with play leverage 0.05 against 0.15 for
starters. In the air model, whose mean response is negative, the low-leverage replacement plays sit near zero,
so starters fall below them.

| 2026 full season, point estimate | QB WAR | skill WAR |
|---|---:|---:|
| split, QBs from the air + YAC models (rejected) | -115.5 | 262.8 |
| split, QBs from the pass model (ships) | 26.8 | 262.8 |
| `model_set="pass"` | 35.6 | 272.8 |

The rejected split QB WAR correlates 0.43 with the `pass` run's (Pearson; Spearman 0.17; 424 QBs). The shipped
split QBs correlate 0.992 with it (Spearman 0.965). They differ from it mainly because the split frame has 593 fewer
passes (49,083 against 49,676): it drops targeted passes without a direction or with an unknown completion. Skill rows are identical with and without the switch.

**Untested option B.** Fit the split models on competitive plays only (naive WP between 5% and 95% at the
snap), so the replacement QBs are measured on the same kind of play as starters. Not run; a research option.

**Cost.** The extra pass fit took 35.4 s of the 138.6 s 2026 split run (49,083 plays, 1,836 levels; peak
1,159 MB). The bootstrap fits it again on every resample.
