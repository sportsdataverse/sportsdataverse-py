# Score margin by minute: real plays and results

For `tests/nba/test_nba_margin_minutes.py`. Real captures, downloaded 2027-01-02 from the public releases; rows are only
filtered (whole games) and columns only dropped.

| File | Rows | Source | Kept |
|---|---:|---|---|
| `plays.parquet` | 10,851 | `espn_{nba,wnba,mens_college_basketball,womens_college_basketball}_pbp` | 21 games; the columns the builder reads plus `order_index` and `game_play_number` |
| `games.parquet` | 21 | `espn_*_schedules`, `nba_crosswalk` | final score, home team, regulation periods, and the NBA's own game id for the 12 games whose official time leading is in `bb_game_flow/nba_live_boxscore_flow_2026.parquet` |

Named games: `231221008` (2003, its plays hold 0-0 rows and the start of an overtime nobody played),
`240207014` (2004, no plays in the last minute), `240620001` (WNBA in halves, two overtimes), `401857031` (four overtimes), `400588150` and `401823872` (baskets
missing from the plays), `401832875` (home and away swapped in the plays), `401820862` (63 plays carry an older score).
