# Per-stat memory corpus

Real NBA data for `tests/nba/test_nba_stat_memory.py` and `tests/tools/test_fit_stat_memory.py`. Nothing is
synthetic or edited: rows are only filtered and columns only dropped. Parquet files are zstd level 19. Seasons
are named by their end year (2013 = 2012-13). No season after 2013 is here: 2014-2026 is the holdout of the
rating these filters are meant for.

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

Regenerate the fit (about 90 seconds on 4 cores once the games are cached):

```sh
uv run --frozen python tools/fit_stat_memory.py OUT.json --poss-dir POSS --raw RAW
```

The slices were cut from the same inputs with a throwaway script; the filters are the ones in the table.
