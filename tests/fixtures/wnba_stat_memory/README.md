<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [WNBA per-stat memory corpus](#wnba-per-stat-memory-corpus)
  - [The rating test](#the-rating-test)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# WNBA per-stat memory corpus

Real WNBA data for `tests/tools/test_fit_stat_memory.py` and `tests/tools/test_gate_stat_memory.py`, the WNBA
counterpart of `tests/fixtures/nba_stat_memory`. Nothing is synthetic or edited: rows are only filtered and columns
only dropped. Parquet files are zstd level 19.

**No season after 2013 was read.** 2014-2026 is the holdout of this rating and has not been scored.

Inputs read on 2026-12-25:

- `wnba_stats_possessions` release assets 1997-2013 (`wnba_possessions_{yr}.parquet`);
- the wehoop-wnba-stats-raw store's `leaguegamelog/{yr}/regular-season{,_p}.json` (box lines, game dates),
  `leaguedashplayerbiostats/{yr}/regular-season_totals.json` (age) and `playerindex/{yr}.json` (height and position);
- wehoop-wnba-stats-data's `models/box_prior_v2.json` (the published rating's box priors, 2006-2013 used).

| File | Rows | What |
|---|---:|---|
| `player_logs_2013_slice.parquet` | 1,145 | leaguegamelog `P` rows of the first 60 regular-season games of 2013 (`game_id` order; May 24 to June 30) |
| `team_logs_2013_slice.parquet` | 120 | Those games' `T` rows |
| `possessions_2013_slice.parquet` | 9,344 | Those games' possessions with both lineups; `season` added |
| `bio_2013_slice.parquet` | 134 | Their players' age, height in inches and position number |
| `fit.json` | | `tools/fit_stat_memory.py --league wnba` output: per stat, both forms tuned on 2007-2010 and scored on 2011-2013, and refit on 2007-2013 |
| `box_prior_models.json` | 8 models | The per-stat rating's box priors, one per season 2006-2013, each trained on the seasons before it (from 1997) |
| `fit_params.json` | | `tools/fit_current_impact.py fit --league wnba` on the per-stat priors of 2007-2013: `WNBA_STAT_MEMORY_PARAMS` |
| `gate_scores.parquet` | 734 | Squared error and possessions of the published and the per-stat rating per weekly date and group, 2007-2013 |

## The rating test

`tools/gate_stat_memory.py --league wnba` applies the NBA test's rules unchanged: weekly dates, the next 28 days,
10,000 resamples of whole seasons, gain in basis points of squared error per possession.

| Seasons | Use | Gain | 95% range | Seasons better |
|---|---|---:|---|---|
| 2007-2013 | everything was chosen here | 1.41 | 0.70 to 2.20 | 7 of 7 |
| 2014-2026 | not scored | | | |

The first row is in-sample: it says the version is worth testing, not that it is better. The tool refuses seasons
after 2013 without `--holdout`; that score can be taken once.

```sh
uv run --frozen python tools/fit_stat_memory.py OUT.json --league wnba --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_box_prior_v2.py panel D38 --league wnba --last 2013 --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py models OUT --league wnba --last 2013 --d38 D38 --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py priors OUT --league wnba --last 2013 --published box_prior_v2.json --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_current_impact.py fit OUT/stat --league wnba
uv run --frozen python tools/gate_stat_memory.py gate OUT --league wnba --raw RAW
```
