# stat_yardage

ESPN NFL summaries (`site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=<id>`), each reduced to
`header`, `drives`, `boxscore`, `gameInfo`, `pickcenter` and `scoringPlays` where present (the whole game is kept) and
named `<id>_trimmed.json.gz`. Read from `sportsdataverse/nfl-raw`, `nfl/espn/raw/<season>/<id>.json.gz`, on its `main`
branch, 2026-12-22. `tests/nfl/test_nfl_stat_yardage.py` reads them.

Each holds plays whose `statYardage` is ESPN's -999 or -100, neither of which a play can lose:

| Game | Plays | What ESPN has |
|---|---|---|
| 260108004, Pittsburgh at Cincinnati, January 2006 | 2601080041667 | -999 on a "Rush" that went nowhere (2nd and 5 at the 5, then 3rd and 5 at the 5), end distance 1004, a drive of "-923 yards" |
| 251030019, October 30, 2005 | 2510300191138 | -100 on a 3-yard rushing touchdown, a drive of "-43 yards" |
| 250918021, September 18, 2005 | 2509180210879 | -100 on a declined penalty, a drive of "-40 yards" |
| 281019019, San Francisco at the Giants, October 2008 | 2810190191489 | -100 on a 15-yard foul; the drive's `yards` is right (17) and its text says "-76 yards" |
| 270916003, September 16, 2007 | 2709160032649 | -100 on a 15-yard foul before a field goal; the drive's `yards` is right (-2) and its text says "-87 yards" |
| 321007028, October 7, 2012 | three kickoffs | -999 on each |

The published `espn_nfl_pbp` seasons 2002-2026 (1,160,059 rows, read 2026-12-22) hold 25 rows at -999 and 23 at -100.
