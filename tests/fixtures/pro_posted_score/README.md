# pro_posted_score fixture

Play-by-play of five games whose feed (stats.wnba.com, stats.nba.com) posts a score its own plays do not support.
`pbp.parquet` has every row of the games and the 15 columns the possession builder reads, cut from the
`wnba_stats_pbp` (seasons 2018, 2019, 2021) and `nba_stats_pbp` (season 2010) releases on 2026-12-26. Real rows, no edits.

| game | final (home-away) | what the feed posts |
|---|---|---|
| `1021800021` LAS-PHO | 80-72 | 78-72 on a first-quarter three that made it 16-18; low scores from then on |
| `1021900079` LVA-WAS | 70-99 | 29-32 on the row that starts the game; the count starts again at 0 in the 3rd quarter |
| `1022100182` CON-NYL | 98-69 | the final 98-69 on a layup at the end of the first half that made it 44-47 |
| `1041800403` WAS-SEA | 82-98 | the 3rd quarter's opening technical free throw already counted on the row that ends the half |
| `0020900216` SAS-CHA | 118-104 | the right score; one made free throw is filed as an untyped row, so the plays are a point short |

The finals are the `boxscoretraditionalv3` team points of each game (the `nba_stats_schedules` release for `0020900216`).
