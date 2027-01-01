# Roles and shot mix of the box stat forecasts

Real NBA rows for `tests/nba/test_nba_stat_role.py`. Nothing is synthetic or edited: rows are only filtered and columns
only dropped, except the counts in the last file. Parquet, zstd level 19. Seasons are named by their ending year. Read on
2027-01-01 from the `sportsdataverse-data` releases and the hoopR-nba-stats-raw store.

| File | Rows | What |
|---|---:|---|
| `player_logs_2013_slice.parquet` | 2,149 | `leaguegamelog`, the first 100 regular-season games of 2012-13 by `game_id`, 13 columns. |
| `plays_2013_slice.parquet` | 16,803 | `nba_stats_pbp`, every field goal try of those games and every play of the first one, 11 columns. |
| `mix_2012_2013_slice.parquet` | 1,851 | `shot_mix_games` output for the player-games of `nba_stat_memory/games_2012_2013_slice.parquet`, with travel. |
| `travel_2013_slice.parquet` | 200 | `game_locations`: how far both teams of the same 100 games had come, with NBA ids. |

The ages, heights and box lines come from `tests/fixtures/nba_stat_memory`.
