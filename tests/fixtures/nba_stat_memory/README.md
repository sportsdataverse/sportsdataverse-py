# Per-stat memory corpus

Real NBA data for `tests/nba/test_nba_stat_memory.py` and `tests/tools/test_fit_stat_memory.py`. Nothing is
synthetic or edited: rows are only filtered and columns only dropped. Parquet files are zstd level 19. Seasons
are named by their end year (2013 = 2012-13). The game data stops at 2013: 2014-2026 is the holdout of the
rating these filters feed, and appears here only as that test's scores and in the walk-forward box priors.

Inputs read on 2026-12-22:

- `nba_stats_possessions` release assets 2004-2013 (`nba_possessions_{yr}.parquet`);
- the hoopR-nba-stats-raw store's `leaguegamelog/{yr}/regular-season{,_p}.json` (box lines, game dates),
  `leaguedashplayerbiostats/2013/regular-season_totals.json` (age) and `playerindex/2026.json` (height and
  listed position).

| File | Rows | What |
|---|---:|---|
| `player_logs_2013_slice.parquet` | 2,149 | leaguegamelog `P` rows of the first 100 regular-season games of 2012-13 (`game_id` order; October 30 to November 26, 2012) |
| `team_logs_2013_slice.parquet` | 200 | Those games' `T` rows |
| `possessions_2013_slice.parquet` | 18,739 | Those games' possessions with both lineups; `season` added |
| `bio_2013_slice.parquet` | 403 | Their players' age, height in inches and position number |
| `games_2012_2013_slice.parquet` | 1,851 | `player_stat_games` output for 2011-12 and 2012-13, every 25th player id (23 players, several with a new team) |
| `fit.json` | | `tools/fit_stat_memory.py` output: per stat, both forms tuned on 2007-2010 and scored on 2011-2013, and refit on 2007-2013 |
| `box_prior_models.json` | 22 models | The per-stat rating's box priors, one per season 2006-2027, each trained on the seasons before it |
| `fit_params.json` | | `tools/fit_current_impact.py fit` on the per-stat priors of 2007-2013: `NBA_STAT_MEMORY_PARAMS` |
| `gate_scores.parquet` | 3,214 | Squared error and possessions of the published and the per-stat rating per weekly date and group, 2007-2026 |

Regenerate the fit (about 90 seconds on 4 cores once the games are cached):

```sh
uv run --frozen python tools/fit_stat_memory.py OUT.json --poss-dir POSS --raw RAW
```

The slices were cut from the same inputs with a throwaway script; the filters are the ones in the table.

## The rating test

`tools/gate_stat_memory.py` runs the published `nba_current_impact` and the per-stat version on the same
possessions, and scores each weekly date on the next 28 days. Gain is the drop in squared error per possession,
in basis points; the range is 10,000 resamples of whole seasons. The rules (its docstring) were fixed first.

| Seasons | Use | Gain | 95% range | Seasons better |
|---|---|---:|---|---|
| 2007-2013 | everything was chosen here | 0.69 | 0.32 to 1.06 | 6 of 7 |
| 2014-2026 | scored once, 2026-12-22 | 0.53 | 0.28 to 0.76 | 12 of 13 |

The first four weeks (0.71, 0.12 to 1.31), possessions with a player who changed teams (0.49, 0.22 to 0.73) and
possessions with a rookie (0.76, 0.47 to 1.04) also gain on 2014-2026.

- **2014-2026 is used up.** A changed version cannot be scored on it.
- **Before publishing:** the unchanged version has to beat the published rating on the weekly dates of 2026-27
  from 2026-12-22 to the end of the regular season, pooled. One season cannot be resampled, so there is no range
  and no group rule. Score it once, after the season's last game.
- `2007-2013` was scored with the scripts this tool was written from; the tool gives the same numbers.
- The box-prior training rows and the filter fit took height and position from the 2026 `playerindex`, as
  `tools/fit_box_prior_v2.py` does. The scored priors took them from each season's own, as the published rating does.

```sh
uv run --frozen python tools/fit_box_prior_v2.py panel D38 --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py models OUT --d38 D38 --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py priors OUT --published box_prior_v2.json --poss-dir POSS --raw RAW
uv run --frozen python tools/fit_current_impact.py fit OUT/stat
uv run --frozen python tools/gate_stat_memory.py gate OUT --raw RAW
```

## The combining step

`sportsdataverse/nba/nba_stat_combine.py` blends each stat's decay average, its Kalman estimate, the last ten games
and the player's age, height and schedule into one estimate: a ridge regression, then boosted trees on what the ridge
missed. Each season's combiner learns from the seasons before it. It is off by default. `--version combine` puts its
lines through the same rating test, with box priors refitted on them and `NBA_STAT_MEMORY_PARAMS` unchanged.

Rule for 2026-27, written on 2026-12-31 before any 2026-27 result was read:

- Score it **once**, after the regular season's last game, on the weekly dates from **2027-01-01** on, pooled.
- It passes only if its gain is above zero against **both** the per-stat version and the published rating. One season
  cannot be resampled, so there is no range and no group rule.
- The step scored is the one merged by the end of 2026-12-31, before the first date it is scored on. That day its ages
  and heights were changed to the ones each season's own file lists (they came from the latest file). A step changed
  after that needs a later start date and its own rule.
- 2014-2026 stays used up: the tool refuses it for this version too.

Development result, 2007 to 2013 (`gate --version combine` with its default seasons), in basis points of squared error
removed, with 95% ranges from resampled seasons:

| Compared with | Gain | 95% range | Seasons better |
|---|---|---|---|
| the published rating | 1.11 | 0.63 to 1.59 | 7 of 7 |
| the per-stat version | 0.40 | 0.23 to 0.58 | 7 of 7 |

This is not a holdout. The step was chosen on these seasons, and the per-stat memories were fitted on them too. It is
the reason to score the step on 2026-27, not evidence to publish it.

For 2026-27, start a new `OUT` after the season's last game: a file already in `OUT` is reused. The gate stops unless all
three versions hold the same possessions of all 1,230 games and every file is of one build, and it never scores the
season twice. Build the published and per-stat inputs in it first (the commands above), then:

```sh
uv run --frozen python tools/gate_stat_memory.py models OUT --version combine --d38 D38 --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py priors OUT --version combine --poss-dir POSS --raw RAW
uv run --frozen python tools/gate_stat_memory.py gate OUT --version combine --raw RAW --seasons 2027 2027 --since 2027-01-01
```
