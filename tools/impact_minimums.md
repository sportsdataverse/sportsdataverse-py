<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball impact minimums](#basketball-impact-minimums)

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
BPM and multi-season BOBAN have no matching refit. WAR is a count. Published ranks stay unchanged.
