# Inputs of the joint impact rating's three optional corrections

Real NBA rows for `tests/nba/test_nba_joint_impact_inputs.py`. Nothing is synthetic or edited: rows are only filtered and
columns only dropped. Parquet, zstd level 19. Seasons are named by their ending year. Read from the
`sportsdataverse-data` releases on 2026-12-31.

| File | Rows | What |
|---|---:|---|
| `nba_possessions_2024_slice.parquet` | 2,385 | `nba_stats_possessions`, the first 12 regular-season games of 2023-24 by `game_id`. |
| `nba_play_by_play_2024_slice.parquet` | 6,539 | `nba_stats_pbp`, every play of those games and of one preseason game, nine columns. |
| `nba_threes_2023.parquet` | 50,883 | `nba_stats_pbp` of 2022-23, all games: the threes of every player who took one in the slice above. |
| `nba_free_throws_2023.parquet` | 28,515 | The same for free throws, six columns. |
| `nba_tracking_value_2016_2019.parquet` | 698 | `nba_tracking_value`, 2015-16 to 2018-19. |
| `nba_stats_hustle_2016_2019.parquet` | 1,398 | `nba_stats_hustle`, regular season, totals and per game, same seasons. |
| `nba_box_prior_2016_2019.parquet` | 698 | `nba_player_impact`, regular season: `o_box_prior`, `d_box_prior`, same seasons. |
| `nba_career_target_2016_2018.parquet` | 516 | `d_target` of `career_rapm_target` over 2013-14 to 2017-18, centered on 2019. |

The last four hold the players with `player_id // 10 % 3 == 0`.
