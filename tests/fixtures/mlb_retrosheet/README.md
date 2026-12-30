<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`mlb_retrosheet` fixtures](#mlb_retrosheet-fixtures)
  - [`parsed/`](#parsed)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# `mlb_retrosheet` fixtures

Real Retrosheet files cut down to a few games, for `tests/mlb/test_mlb_retrosheet.py`. Each zip sits at the path it has
under <https://www.retrosheet.org/>, with Retrosheet's own member names, folders, line order and CRLF line ends. Lines
were removed; none was edited. Downloaded 2026-12-24.

> The information used here was obtained free of charge from and is copyrighted by Retrosheet. Interested parties may
> contact Retrosheet at "www.retrosheet.org".

| Archive | Members | Kept |
|---|---|---|
| `WPBL/WPBLdata.zip` | 15 files | BSH202608020 and BSH202609110, first rows of the reference files |
| `CurrentNames.csv` | not an archive | whole file |
| `ballparks.zip` | `ballparks.csv` | first four rows |
| `chadwick.zip` | `seasons/1871/GL1871.TXT`, `gamelog/GLWS.TXT` | not a Retrosheet archive: game log lines, see below |
| `downloads/1871/1871csvs.zip` | `1871/1871allplayers.csv`, `1871/1871batting.csv`, `1871/1871fielding.csv`, `1871/1871gameinfo.csv`, `1871/1871pitching.csv`, `1871/1871teamstats.csv` | FW1187105040, the first National Association game |
| `downloads/1949/1949csvs.zip` | `1949allplayers.csv`, `1949batting.csv`, `1949fielding.csv`, `1949gameinfo.csv`, `1949pitching.csv`, `1949teamstats.csv` | LCB194906051, whose batting has `value`, `lower` and `upper` lines |
| `downloads/2019/2019csvs.zip` | `2019allplayers.csv`, `2019batting.csv`, `2019fielding.csv`, `2019gameinfo.csv`, `2019pitching.csv`, `2019teamstats.csv` | ANA201904040 and CHN201904080 |
| `downloads/allplayers.zip` | `allplayers.csv` | three players, every season and team |
| `downloads/biodata.zip` | `biofile0.csv`, `coaches0.csv`, `managers0.csv`, `umpires0.csv`, `relatives.csv` | first rows, and the Aaron brothers |
| `downloads/discreps.zip` | `discreps.csv` | first four rows |
| `downloads/gameinfo.zip` | `gameinfo.csv` | the two 2019 games and five with values typed by hand (attendance `6500?`, temperature `unknown`, `pbp` `Y`, `htbf` `TRUE`, a suspended game) |
| `downloads/natlassn.zip` | `allplayers.csv`, `batting.csv`, `fielding.csv`, `gameinfo.csv`, `pitching.csv`, `teamstats.csv` | the same game |
| `downloads/plays/2019plays.zip` | `2019plays.csv` | the same two games; ANA201904040 is in Retrosheet's file twice (90 plays, 180 lines) and both copies are kept |
| `ejections.zip` | `ejections.csv` | first four rows |
| `events/1925eve.zip` | `1925.EDA`, `1925BOS.EVA`, `BOS1925.ROS` | the first game of two files and one roster |
| `events/allebe.zip` | `1905.EBE`, `1910.EBE` | the first game of two seasons |
| `rosters.zip` | `ANA2019.ROS`, `CUW1920.ROS`, `ALS2019.ROS` | three whole rosters; `CUW1920.ROS` is UTF-8 with accents |
| `schedule/schedule.zip` | `1877schedule.csv`, `1904schedule.csv`, `2020schedule.csv`, `2020sched-orig.csv`, `2024schedule.csv` | first five lines of five seasons: 1904 has no header, 2020 has two files, 2024 has a Location column |
| `teams.zip` | `teams.csv` | first four rows |
| `transactions/tranDB.zip` | `tran.txt` | first four rows |

`chadwick.zip` holds lines of Retrosheet game logs from the Chadwick Baseball Bureau's copy
(<https://github.com/chadwickbureau/retrosheet>, commit `9613071`, 2026-12-16): the first three games of
`seasons/1871/GL1871.TXT`, and the 1903 and 2019 World Series from `gamelog/GLWS.TXT`.

The tests check the 2019 games against each other: the plays add up to the score, the line score and every batter's and
pitcher's box line.

## `parsed/`

Rows of the loaders' own output, unchanged, for the ratings, the expectancy tables and the shared play-by-play map
(`tests/mlb/test_mlb_retrosheet_expectancy.py`, `test_mlb_retrosheet_elo.py`, `tests/common/test_canon_retrosheet.py`).

| File | Rows |
|---|---|
| `plays.parquet` | five whole games: CHN190807160 (the home team bats first), CIN196805260 (a tie), CAL196805102 (a steal of home), BOS197510210 (12 innings, 1975 World Series), CHN202105042 (7 innings, then automatic runners) |
| `games.parquet` | those five, and every game of 1871 to 1875 |
| `game_logs_1876.parquet` | every game of 1876, nine columns |
| `mlb_re24_matrix_2023_2024.parquet` | not Retrosheet: `load_mlb_re24_matrix([2023, 2024])`, made from MLB's own feed, for the comparison |

`gl2024.txt` is the first game of [Chadwick's 2024 regular-season log](https://raw.githubusercontent.com/chadwickbureau/retrosheet/master/seasons/2024/gl2024.txt),
captured December 29, 2026 to exercise the lowercase filename and nonconsecutive seasons.
