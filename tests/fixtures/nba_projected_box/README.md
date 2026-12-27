# NBA projected box fixtures

Real rows for `tests/nba/test_nba_projected_box.py`, cut 2026-12-25 from the `nba_stats_player_game_logs` and
`nba_stats_injury_report` releases (regular seasons, only the columns the module reads).

| File | Rows | Source | Notes |
| --- | --- | --- | --- |
| `game_logs.parquet` | 3,933 | `player_game_logs_2027` | 2026-10-20 to 2026-11-12, every team |
| `prior_game_logs.parquet` | 26,651 | `player_game_logs_2026` | the whole 2025-26 regular season |
| `injury_report.parquet` | 1,533 | `injury_report_2027` | games to 2026-11-12; what the last reports before tip-off say: each player's last row, and each team's and game's latest rows. `project_box` returns the same frame from these as from all of them |
| `morning_report.parquet` | 91 | `injury_report_2027` | the last report by 10 AM ET on 2026-11-02 for that day's games; eight teams had not filed |
| `evening_report.parquet` | 61 | `injury_report_2027` | the 5:00 PM ET report of 2026-11-01 for the same games; Milwaukee is "not yet submitted" there and has no rows in later ones |
| `prior_injury_report.parquet` | 1,322 | `injury_report_2026` | one row per 2025-26 game: last season's report only decides which games count toward the league rates |
| `study.parquet` | 3,312 | the study that picked and scored the method | its own output for the same games, before this module existed: chance of playing (`p`) and the line (`x_*`) |

The study ran scikit-learn's classifier; the module scores the exported trees in numpy.

The module differs from the study in two places on purpose, and neither is in `study.parquet`: on the day a traded
player first plays for a new team, the study also counted the old team's game that day as missed; and a player
listed Out for the last game gets a fixed chance while the team's report is not filed.

The report prints start times without AM or PM. 12 is midday; every other hour is PM, 11 included: all 20 games
printed "11:00 (ET)" from 2021-22 to December 2026 were 11 PM starts on the West Coast.
