<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball reliability with the model refitted in each half](#basketball-reliability-with-the-model-refitted-in-each-half)
  - [Answer](#answer)
  - [Files](#files)
  - [Rules, set before scoring](#rules-set-before-scoring)
  - [Eras](#eras)
  - [Providers and producers](#providers-and-producers)
  - [Not covered](#not-covered)
  - [Rebuild](#rebuild)
    - [Historical WNBA support](#historical-wnba-support)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Basketball reliability with the model refitted in each half

Results of `tools/check_refit_reliability.py`. The question: when a player metric is fitted on the same games it is
judged on, is its split-half reliability wrong? Each metric is computed twice on the same halves of a season:

- `once`: whatever the season-level fit supplies is held fixed, and only the games are split.
- `refit`: everything estimated from the games is estimated again inside each half.

The tool's docstring says what that means for each metric. Method after Guan, Zhou and Wang (2026, arXiv 2612.33974).

## Answer

From 2025 and 2026, overall ratings (`verdicts.csv`; reliability of half a season, `once` then `refit`):

| Rating | NBA 2025 | NBA 2026 | WNBA 2025 | WNBA 2026 | Verdict |
|---|---|---|---|---|---|
| Adjusted RAPM | 0.68, 0.60 | 0.65, 0.57 | 0.71, 0.60 | 0.77, 0.57 | down in both leagues |
| Box-prior RAPM | 0.79, 0.70 | 0.77, 0.67 | 0.82, 0.74 | 0.84, 0.74 | down in both leagues |
| WAR from adjusted RAPM | 0.96, 0.74 | 0.96, 0.72 | 0.95, 0.80 | 0.95, 0.79 | down in both leagues |
| SPM | 0.86, 0.81 | 0.84, 0.81 | 0.84, 0.60 | 0.86, 0.75 | NBA unclear, WNBA down |
| Plain RAPM | 0.43, 0.47 | 0.31, 0.43 | 0.19, 0.43 | 0.28, 0.45 | NBA unclear, WNBA and college up |

Four-factor RAPM, shooter talent and the on-court control did not move anywhere. How to read the rest:

- For plain RAPM `once` is a way nobody here uses: `nba_model_validation.reliability` already refits each half.
- Halving the prior does not explain the drop in adjusted RAPM (`prior_checks.csv`, added after scoring). A half rated
  with all of last season behind it tracks the other half's plain RAPM no better than one rated with half of it.
- Adjusted RAPM compared year over year also shares games through its prior. Pairs that share them agree 0.02 (NBA) and
  0.04 (WNBA) better than pairs that do not. Plain RAPM shows no such gap.
- The drop in SPM includes the noise of fitting its coefficients on half a season.
- The WAR test uses WAR from adjusted RAPM alone. The published `war` averages three ratings, and its coverage is not
  known. With the rating held fixed, which is all the range claims to cover, the halves agree for 86% to 99% of players.

## Files

| File | One row per | Read it for |
|---|---|---|
| `verdicts.csv` | league, provider, metric, part | the answer: `moved up`, `moved down`, `did not move` or `unclear`, from 2025 and 2026 only |
| `summary.csv` | league, provider, season, metric, part | every season, with a number or the reason there is none (`status`) |
| `curves.csv` | the same, by era and span | refit reliability by sample size, and the sample where it reaches one half |
| `minimums.csv` | ranked metric, era and span | the published minimum beside that sample, in the same unit. A `half_signal` above `largest_n` is extrapolated; `observed_n` is where the binned data itself reaches one half |
| `prior_checks.csv` | league, season | what the adjusted RAPM prior does to the comparison (added after scoring) |
| `war_coverage.csv` | league, season | how often two halves agree within the published WAR range (it is a 90% range) |
| `checks.csv` | check | the placebo rule and the WAR range rule |
| `producers.csv` | league, season, producer, metric | the same season through other producers |
| `scored_<league>.json` | league | when the test seasons were scored, on which commit and code |

## Rules, set before scoring

- Halves alternate through the season's games in date order (id order in college, whose files have no date). The NBA
  and WNBA also get five random splits; `random_lo` and `random_hi` are the range of their changes. WAR has no random
  splits.
- A player counts with half the league's on-court net rating minimum in each half: 1,550 possessions (NBA), 800 (WNBA),
  550 (men), 300 (women), offense plus defense. Shooters need 50 shots in each half. The `_all` columns count everyone.
- Reliability is Pearson r. Ranges are 95%, from 1,000 resamples of players. `r_refit_full` is
  `2r / (1 + r)`, an estimate for the full season.
- A season moved when the change is at least 0.05 and its range leaves out 0. The verdict needs 2025 and 2026 to agree.
- Seasons through 2024 are descriptive. 2025 and 2026 were scored once.

## Eras

| League and source | Breaks |
|---|---|
| NBA lineups | 1997-2015 rebuilt from quarter box scores, 2016-2026 from rotation data |
| WNBA lineups | 1997-2005, 2006-2026 |
| NBA and WNBA official shots | before 2011, 19% to 36% of shots have no location; later files locate nearly all of them |
| College possessions | 2011-2015, 2016-2019, 2020-2026; 2010 is unusable: 179 men's and 98 women's games, with all ten players on 4% and 0% of possessions |
| ESPN college shots | before 2014 a miss has no point value, so it is read from the shot type |

## Providers and producers

- Ratings: stats.nba.com and stats.wnba.com (pro), stats.ncaa.org (college). ESPN's files carry no lineups, so it has no
  ratings to check. Shooter talent is checked on both providers in every league.
- Producers, NBA and WNBA: the published possession release, the published ratings, the possession files archived on
  2026-12-05, and a fresh parse of the raw store for 2005, 2019 and 2024. The R packages read the same release files, so
  they are not a separate producer.
- College: one producer, `ncaa-mbb-hoops-data` and `ncaa-wbb-hoops-data`.

## Not covered

- EPV added: the league model has no player term, and refitting its booster in every half costs too much.
- BPM and box BPM: fixed published weights, so nothing is fitted per player.
- Current-season impact and BOBAN: filters that run in date order, so random halves do not apply.
- Matchup and play-type defense: season totals from the source, with no rows per game.
- The men's three-season RAPM pool: its producer already refits each half by game.

## Rebuild

Inputs are the published `*_stats_possessions` release files, the raw stats stores, and the shot files of the sibling
data repositories, as they were on 2026-12-22. See the tool's usage text. The full source files remain external.


The impact gate sensitivity check uses the raw NBA and WNBA stores and six
`{league}_stats_possessions` files pinned in `impact_sources.json`. Check out the
listed raw revisions under the directories read by `check_refit_reliability._store`.
Run `python -m tools.impact_intervals --data SDV_ROOT --releases DOWNLOADS --out OUTPUT`.
The 2024 prior is refitted separately per half. The 2025 and 2026 regular-season
games are split twice, first in alternating order and then by a fixed seeded shuffle.
The splits reuse seasons. Neither is a new untouched holdout.

`impact_pairs.parquet` contains 36,648 paired observations. A league-local cluster
index links a player's two seasons without keeping source IDs. `impact_intervals.csv`
reports each of the 24 league, metric and side combinations for both splits.
Within each season and half, center on players with at least 25 possessions per
half. The `all_` fields use that population. The last five fields describe players
at or above the indicated minimum **in both halves**. These observed correlations
include higher-volume players. They cannot replace the original fitted
`holdout_r` at the exact proposed minimum.

The 95% intervals use 1,000 percentile bootstrap draws over whole players with
the fitted halves and centering held fixed. With fewer than 30 distinct players,
report counts alone. Defensive WNBA RAPM and adjusted RAPM have only 16 and 14
qualifying players in the two splits at the published minimum. The eight unsupported
proposals have no fitted candidate and are shown only against the existing minimum.
Keep all release gates unchanged until the original support and held-out checks pass.

**Defense by role and period.** Append `--partial-nba SNAPSHOT` to
the impact interval command for the separate defense study. Use the raw
revisions and verified 2027 files in `defensive_sources.json` plus
the original possession hashes for 2024–26. The fixture contains only
anonymous player clusters and fitted pairs. Classify the player index's
position number as backcourt through 2.5 or frontcourt from 3.5. Keep
unknown positions separate. Center before selecting any role, then
bootstrap whole players at the unchanged threshold for each split.
Alternate and seeded assignments reuse games and must never be added.

The additional period is a 434-game NBA snapshot, separate from the
2025 and 2026 holdouts. The standard complete-lineup filter retained
85,429 of 85,433 possessions. Neither defensive RAPM floor had an
eligible player in this short period. Defensive SPM supported 149 and
167 players, defensive BPM 221 and 237. Current possessions subsequently
advanced past this snapshot's fit. Recheck the complete season against
a synchronized card before reconsidering any public gate.

No new WNBA season was available. Eight WNBA defensive RAPM rows
still have only 5–13 eligible players each. Of the 32 WNBA backcourt
and frontcourt rows across all defensive measures, just 14 supported
intervals. Retain the 30-player minimum and all published eligibility
rules.

### Historical WNBA support

Run `python -m tools.impact_intervals --data SDV_ROOT --releases DOWNLOADS --out DIRECTORY --wnba-history`
with the raw revision and possession files pinned in `wnba_history_sources.json`.
Use 2020 (132 games) for warm-up. The 2021, 2022 and 2023 seasons (192, 216 and
240 games) yield 3,656 anonymous defensive pairs in
`wnba_history_pairs.parquet`. Replay the 96 rows of
`wnba_history_roles.csv` with the same player minimum and split rules.
Even before splitting by role, the twelve defensive RAPM and adjusted
RAPM samples contain at most ten eligible players apiece. Both 2021 splits
have zero players at either floor. The prior 64 role estimates reproduce to
within 1e-8 after adding the 1,168 new pairs. No RAPM sample supports
an interval. These earlier development seasons cannot be pooled with
the holdouts or used to justify changing the published thresholds.
