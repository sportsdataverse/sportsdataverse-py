# One season of joint impact from its files

Real WNBA rows for `tests/nba/test_nba_joint_impact_build.py`. Nothing is synthetic or edited: rows are only filtered and
columns only dropped. Parquet is zstd level 19. Read on 2027-01-02 from the `sportsdataverse-data` releases and the
wehoop-wnba-stats-raw repository. "The games" are the first 20 of the 1999 regular season and the first 2 of its playoffs.

| File | Rows | What |
|---|---:|---|
| `wnba_possessions_1999.parquet` | 3,292 | `wnba_stats_possessions`: the games. |
| `wnba_play_by_play_1999.parquet` | 9,088 | `wnba_stats_pbp`: the games. |
| `wnba_play_by_play_1997.parquet`, `..._1998.parquet` | 3,888, 3,977 | The same release: threes and free throws of the first 60 regular-season games, with the possession each belongs to. |
| `wnba_player_impact_1999.parquet` | 188 | `wnba_player_impact`: the published box prior of the players in the games. |
| `raw/` | | `leaguegamelog`, `leaguedashplayerbiostats` and `playerindex` of 1999: the games and those players. |
| `pack_1999.zip` | | What `tools/models/joint_impact/every_step.py pack --league wnba --season 1999` wrote: the belief after 1998, the sums of 1997 and 1998, and the earlier games of those players. Its pickled models are left out. |
| `box_prior_model.json` | | The one model it held, as numbers. |
