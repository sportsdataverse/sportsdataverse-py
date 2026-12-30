<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball impact minimums](#basketball-impact-minimums)
  - [Independent replay with a prior-season buffer](#independent-replay-with-a-prior-season-buffer)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Basketball impact minimums

Run `python -m tools.impact_minimums` to reproduce the report from the checked-in sample.
To refresh it, use `--releases DIRECTORY` with the 2025 and 2026
`{league}_player_impact_{year}.parquet` files from the
[nba_player_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_player_impact)
and [wnba_player_impact](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_player_impact)
releases. The projection retains possessions, finite-value flags and rank availability
for 1,570 regular-season player-seasons. No player identifiers are needed.

[The split-half refits](../tests/fixtures/bb_refit_reliability/README.md) estimate the half-signal
sample separately for each rating and side. Use the current era through 2024 only to propose
a minimum rounded up to two significant digits. Require an observed half-signal crossing
and a proposal within the largest bin median. Score that fixed proposal with the pooled
2025–26 refit curve, with the same support checks. The held-out value is fitted reliability
at the proposed sample, not a year-specific correlation.

[The report](../tests/fixtures/bb_refit_reliability/impact_candidates.csv) compares proposed
eligibility with actual ranked players in each release. Review means the held-out curve
reaches 0.5 there. Added and removed are counterfactual counts even for failed proposals.
Eight of 18 league-metric combinations merit review. The WNBA adjusted RAPM offensive
and total proposals fail the holdout. The remaining eight lack support.
BPM and multi-season BOBAN have no matching refit. WAR is a count. This first report changes no rank.

## Independent replay with a prior-season buffer

Run `python -m tools.evaluate_impact_gates --data SDV_ROOT --releases DOWNLOADS --out OUTPUT`.
The raw stores used were hoopR-nba-stats-raw at `e4eb6da649` and wehoop-wnba-stats-raw at
`13be9de13`. Supply the corresponding 2016–26 NBA and 2006–26 WNBA possessions releases.
The [refit curves](../tests/fixtures/bb_refit_reliability/impact_refits.csv) use alternating
regular-season games in date and game ID order. Each half estimates RAPM and SPM afresh.
Adjusted RAPM uses only that half of the previous season for its prior and skips the first
year. BPM keeps its published coefficients and recomputes player and team inputs by half.

Training ends in 2023. Reserving 2024 for priors avoids sharing training games with the
2025–26 holdout. The replay uses the same support, rounding and 0.5 rules as above.
The [review table](../tests/fixtures/bb_refit_reliability/impact_gate_review.csv) covers
24 league-metric pairs. Thirteen reach half signal. WNBA offensive BPM and offensive
and total adjusted RAPM fall short. Neither league supports plain RAPM or defensive
adjusted RAPM. These are the same held-out seasons as the first analysis, so this is a
sensitivity check. A new season would provide independent confirmation. The ranks
use the thirteen values (`rate_gates.IMPACT_MIN_N`); every other rating keeps the on-court gate
of its side. Retain the time-ordered BOBAN treatment and the WAR count exemption.
