# Real rows for the injury and career-length study

Cut from public release files on December 26, 2026, with only the columns the study reads. Used by
`tests/tools/test_injury_and_career_study.py`.

| File | Source | Rows kept |
|---|---|---|
| `game_logs.parquet` | `nba_stats_player_game_logs`, 1997 to 2026 | Michael Jordan, Vince Carter, Manu Ginobili and LeBron James, all seasons; Paul George and Chris Paul, 2022 |
| `schedule_2022.parquet` | `nba_stats_schedules` | every 2022 game of the Clippers and the Suns |
| `injury_report_2022.parquet` | `nba_stats_injury_report` | every 2022 report line of Paul George and Chris Paul |
| `rosters.parquet` | `nba_stats_rosters` | birth dates of the six players |
| `nfl_injuries.parquet` | nflverse `injuries` | Kansas City 2019, weeks 1, 8 and 9; Chargers 2024, week 8 |
| `nfl_weekly_rosters.parquet` | nflverse `weekly_rosters` | the same teams and weeks, plus Chargers week 7 |

Kansas City's week 1 of 2019 lists nobody as inactive, which is the fault the study drops. The Chargers' week 8 of 2024
has three rows with "Note" where the game status belongs.
