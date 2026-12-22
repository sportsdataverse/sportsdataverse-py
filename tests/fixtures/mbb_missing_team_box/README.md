# Missing team box fixture (2025 men's, 2010 women's)

Real rows of the published ESPN releases, read on 2026-12-22 with sportsdataverse-py `dbf8b759`
(`load_mbb_schedule`, `load_mbb_team_boxscore`, `load_mbb_player_boxscore` and their `wbb` twins),
cut to the columns the possession estimate needs plus the schedule display names. Values and dtypes are unchanged.

| file | rows | what |
|---|---|---|
| `schedule_mens_2025.parquet` | 12 | the season's 7 finished games with no ESPN team box, and 5 boxed ones |
| `team_box_mens_2025.parquet` | 10 | the 5 boxed games |
| `player_box_mens_2025.parquet` | 367 | 11 games: ESPN has no player box for 401729957 (Drake v St. Ambrose) |
| `schedule_womens_2010.parquet` | 7 | 2 games with a player box and no team box, and 5 boxed ones |
| `team_box_womens_2010.parquet` | 10 | the 5 boxed games |
| `player_box_womens_2010.parquet` | 60 | starters only: ESPN lists 5 players a side that season |

The 7 men's games: 401725735 Brigham Young v Kansas State, 401714520 James Madison v Southern Miss,
401711714 Queens v Stetson, 401729957 Drake v St. Ambrose, 401722003 Bryant v Dean, 401720999
Southern Miss v Bowling Green, 401706980 TCU v Florida A&M. The 5 boxed men's games are the season's
first by id whose player points equal the final score.

Used by `tests/mbb/test_mbb_missing_team_box.py`.
