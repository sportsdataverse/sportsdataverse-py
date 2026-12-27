<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [WNBA per-stat memory corpus](#wnba-per-stat-memory-corpus)
  - [The rating test](#the-rating-test)
    - [The one score of 2014-2026: run plan, written before it was taken](#the-one-score-of-2014-2026-run-plan-written-before-it-was-taken)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# WNBA per-stat memory corpus

Real WNBA data for `tests/tools/test_fit_stat_memory.py` and `tests/tools/test_gate_stat_memory.py`, the WNBA
counterpart of `tests/fixtures/nba_stat_memory`. Nothing is synthetic or edited: rows are only filtered and columns
only dropped. Parquet files are zstd level 19.

**Everything was chosen on seasons up to 2013.** 2014-2026 was the holdout: it was scored once, on 2026-12-26, and
the per-stat rating did not pass. Only `gate_scores.parquet` holds anything from those seasons.

Inputs read on 2026-12-25 (the holdout's on 2026-12-26):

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
| `gate_scores.parquet` | 2,098 | Squared error and possessions of the published and the per-stat rating per weekly date and group, 2007-2026 |

## The rating test

`tools/gate_stat_memory.py --league wnba` applies the NBA test's rules unchanged: weekly dates, the next 28 days,
10,000 resamples of whole seasons, gain in basis points of squared error per possession.

| Seasons | Use | Gain | 95% range | Seasons better |
|---|---|---:|---|---|
| 2007-2013 | everything was chosen here | 1.41 | 0.70 to 2.20 | 7 of 7 |
| 2014-2026 | scored once, 2026-12-26 | 0.73 | -0.25 to 1.70 | 9 of 13 |

The first row is in-sample: it said the version was worth testing. The second is the test, and **it fails**: the gain is
positive but its range reaches below zero, so the certainty rule does not hold. The main rule and the three no-harm
rules hold (first four weeks 0.42, -1.35 to 1.88; a player who changed teams 0.86, -0.26 to 1.93; a rookie 0.89, -0.02
to 1.81). The result does not say the version is worse: seasons swing from -2.61 (2024) to 3.92 (2025).

- The published WNBA rating stays as it is, and **2014-2026 is used up**: the tool refuses to score it again.
- A changed version, or this one again, needs WNBA games from 2027 on and a rule written first; until then the tool
  refuses those seasons.
- Found in review, after the score: three games hold long stretches as single possessions of 24 to 64 points
  (1021800021, 1021900079 and 1022100182). Both versions read them alike. Leaving out the 10 of 210 weekly dates they
  touch gives 0.77 (-0.25 to 1.76), so the rule fails either way. The recorded result is the full one.

### The one score of 2014-2026: run plan, written before it was taken

2026-12-26. The rules are the tool's own, fixed in #1802 and #1973, and nothing is refitted or retuned:

- **Main:** the pooled gain over 2014-2026 is above zero. **Certainty:** so is the low end of its 95% range.
- **No harm:** the 95% range is not wholly below zero in the first four weeks, for players who changed teams, or for
  rookies. All five must hold.
- Box priors: the committed models for 2006-2013, and one model a season for 2014-2026, each trained only on earlier
  seasons (`models --last 2026`; heights and positions from the 2026 `playerindex`, as the NBA test's training rows).
- Inputs read 2026-12-26: possessions release files and raw store files 1997-2026, and `box_prior_v2.json` (sha256
  `134fb3f0028c40c8...`). All are complete regular seasons; the 2018 forfeited game has no possessions.
- Rehearsal on 2007-2013 with the same inputs gave the numbers in the table above (1.409, 0.702 to 2.195), and models
  equal to the committed ones.
- The rebuilt "published" side was compared with the released `wnba_current_impact` on 210 weekly dates: 0.3% of
  possessions belong to players whose rating differs by more than 0.05. Almost all other differing rows are players
  with no possession that season. Both sides of the test read the same ages and heights, so this is left as it is.
- Whatever comes out is recorded here. 2014-2026 is then used up for this rating.

```sh
uv run --frozen python tools/fit_stat_memory.py OUT.json --league wnba --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_box_prior_v2.py panel D38 --league wnba --last 2013 --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py models OUT --league wnba --last 2013 --d38 D38 --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py priors OUT --league wnba --last 2013 --published box_prior_v2.json --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_current_impact.py fit OUT/stat --league wnba
uv run --frozen python tools/gate_stat_memory.py gate OUT --league wnba --raw RAW
```

The 2014-2026 score came from the tool at #1973 (`panel --last 2026`, `models --last 2026`, `priors --last 2026`, then
`gate --seasons 2014 2026 --holdout`, a flag since removed). Its `box_prior_models.json` for 2006-2026 has sha256
`4f593059ef7b3cbb...`.
