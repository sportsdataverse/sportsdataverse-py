# nba_unplayed_periods fixture

The three NBA games whose stats feed has a period nobody played, or rows filed under none:

| game | date and score | what the feed has |
|---|---|---|
| `0011000018` | preseason, 2010-11 season, 83-97 | a blank row filed under period 0 |
| `0021500916` | regular season, 2015-16, 117-115 | an overtime that is only started; the box score has 48 minutes |
| `0012100014` | preseason, 2021-22 season, 87-77 | a fourth quarter that is only started and ended; three were played |

Every row of the games, cut from the `nba_stats_pbp`, `nba_stats_game_lineups`, `nba_stats_possessions` and
`nba_stats_schedules` releases (seasons 2011, 2016 and 2022) on 2026-12-26. Real rows, no edits.
Every published season was read, NBA 1996-97 to 2026-27 and WNBA 1997 to 2026: these three and the WNBA game in
`wnba_blank_period_zero` are the only ones.
