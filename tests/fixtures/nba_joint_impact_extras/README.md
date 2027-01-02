# More steps of the joint impact rating

Real NBA rows for `tests/nba/test_nba_joint_impact_extras.py` and `tests/nba/test_nba_stat_pace.py`. Nothing is synthetic
or edited: rows are only filtered and columns only dropped. Parquet, zstd level 19. Seasons are named by their ending
year. Read on 2027-01-01 from the `sportsdataverse-data` releases and the hoopR-nba-stats-data repository.

| File | Rows | What |
|---|---:|---|
| `nba_possessions_2024_slice.parquet` | 3,578 | `nba_stats_possessions`: the 14 games of `nba_joint_impact_steps` with the clock, and the last 4 preseason games of 2023-24 with both lineups on every row. |
| `nba_free_throws_goaltending_2023_slice.parquet` | 11,809 | `nba_stats_pbp`: free throws and goaltending calls of the first 250 regular-season games of 2022-23. |
| `nba_free_throws_goaltending_2024_slice.parquet` | 677 | The same for those 14 games of 2023-24, and the goaltending calls of the 100 games of `bb_box_prior_v2`. |
| `nba_head_coach_runs.parquet` | 169 | Head coaches by run of games, 2011 to 2013, 2023 and 2024, without names. |
| `nba_first_last_games_2023_2024.parquet` | 2,204 | Every player's first and last regular-season game of both seasons, with the team. |
