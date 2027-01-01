# Further steps of the joint impact rating

Real NBA rows for `tests/nba/test_nba_joint_impact_steps.py`. Nothing is synthetic or edited: rows are only filtered and
columns only dropped. Parquet, zstd level 19. Seasons are named by their ending year. Read on 2027-01-01 from the
`sportsdataverse-data` releases and the hoopR-nba-stats-raw store.

| File | Rows | What |
|---|---:|---|
| `nba_possessions_2024_slice.parquet` | 2,747 | `nba_stats_possessions`, the 12 games of `nba_joint_impact_inputs` and the first 2 playoff games of 2023-24, with `offense_team_id`. |
| `nba_team_games_2024_slice.parquet` | 28 | `nba_stats_player_game_logs`, one row per team of those games: date, matchup, team. |
| `nba_players.parquet` | 450 | The players of `bb_box_prior_v2`: height and draft slot (`playerindex`; 84 undrafted) and `moved_seasons` output over 1997 to 2026. |
