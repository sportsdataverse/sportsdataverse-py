# College games read while they were being played, and one finished overtime game

| File | What |
|---|---|
| `mbb_401926140_live.json.gz` | San Diego State at UCLA, ESPN's game summary read 2026-12-30 12:09 AM ET with 5:40 left in the second half; `header`, `boxscore`, `plays` and `format` kept as served |
| `wbb_401912976_early.json.gz`, `wbb_401912976_late.json.gz` | Alcorn State at LSU, two of the 210 reads of 2026-12-27, first quarter and third quarter. The watcher that saved them kept `header`, `plays` and, of the box, each player's id and `starter` |
| `mbb_401804831_plays.parquet`, `mbb_401804831_player_box.parquet` | 401804831, a 2025-26 game that ended in overtime, 97 to 94: rows of the published ESPN play-by-play and player box, cut to the columns the walk reads plus the score and minutes |

Used by `tests/mbb/test_college_live_stints.py`.
