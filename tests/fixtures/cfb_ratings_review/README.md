<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [CFB ratings publication review](#cfb-ratings-publication-review)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# CFB ratings publication review

**Hold publication.** The December 2026 local rehearsal passed the engine, consumer scale and frozen game checks. The combined fit lacks a source revision (`sportsdataverse_sha` is null). Keep historic files with unknown lineage unchanged. Verify the producer and consumer revisions, require an independent review of the staged assets and obtain explicit publication approval before any change to live data. Passing this diagnostic never activates a fit.

Run the following from the repository root.

```sh
p=tests/fixtures/cfb_ratings_review
python -m tools.validation.cfb_ratings_review "$p/pregame_fit.json" "$p/identified.parquet" "$p/ratings.parquet" "$p/gop_pregame_fit.json" "$p/gop.parquet"
```

The two JSON files are the unchanged local candidate manifests from the [CFB producer](https://github.com/sportsdataverse/cfbfastR-cfb-data/pull/238). The Parquet files project real cached inputs from two independent rehearsals. No games were sampled. Each case used the producer's `data.build_game_frame(seasons, snapshot_only=True)` with its own frozen weekly, games and ratings cache. Retain all seven columns of `fit_pregame.gop_frame_digest` for both frames. For the identified snapshot also keep week, home and away IDs, the two rating engine markers and the two pregame net ratings. The consumer rating panel contains the team, season, through-week, engine and adjusted net fields from all four locally rebuilt weekly releases.

- `identified.parquet` uses 1,763 training games from 2022–24 and 607 held-out games in 2025. The `ratings.parquet` panel has 8,087 rows from engine `adj-epa-margin-2026-11-25`. Both teams' game inputs must match ratings through the preceding week. The observed scale ratio was 1.04125.
- `gop.parquet` uses a separate 2014–23 fit on 5,674 games and 1,202 holdout games from 2024–25. All 607 overlapping 2025 game keys, predictor values and outcomes match. Compare this fit against the frozen reference coefficients in the producer's `gop_holdout_compare.py`. This is evidence about the independent GOP fit only.

The independent refit reduced margin MAE from 13.0776 to 12.8228. Brier score moved from 0.1957 to 0.1947. The producer's paired bootstrap interval for the Brier change spanned zero (−0.0025 to +0.0004). The GOP result alone cannot authorize a consumer model replacement.
