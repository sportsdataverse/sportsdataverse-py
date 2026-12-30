<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ESPN drive starts and replay](#espn-drive-starts-and-replay)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ESPN drive starts and replay

These are ESPN Site v2 game summaries from the sportsdataverse/nfl-raw archive at
`nfl/espn/raw/{season}/{event_id}.json.gz`, read December 27, 2026 (the last three December 30). The archive supplies
no fetch date. The files keep the unmodified header, drives, boxscore, gameInfo, pickcenter
and scoringPlays keys where present, following the trimming instructions in ../README.md.

| Season | ESPN event | NFL game | NFL plays |
| --- | --- | --- | --- |
| 2012 | 320920029 | 2012_03_NYG_CAR | 2116, 2675 |
| 2012 | 320923007 | 2012_03_HOU_DEN | 3738 |
| 2012 | 321007028 | 2012_05_ATL_WAS | 2080 |
| 2013 | 330915034 | 2013_02_TEN_HOU | 4034 |
| 2011 | 311106023 | 2011_09_BAL_PIT | 97 |
| 2014 | 400554207 | 2014_04_GB_CHI | 3318 |
| 2024 | 401671730 | 2024_07_SEA_ATL | 2485 |

The assertions in `test_nfl_legacy_spots.py` use nflverse yardline_100, yards_gained,
complete_pass and receiving_yards from those plays in the published nfl-data model_pbp
files. The 2012 ESPN sequence numbers differ from NFL play IDs. The first Tolbert catch
at CAR 34 is stamped 12:15 by ESPN and 12:49 by the NFL feed.

The conflicting_clocks.json fixture projects each scoring play and its preceding row from
the published nfl-data ESPN play-by-play files for 2014, 2015, 2018 and 2019. The snap
and quarter come from the corresponding model_pbp files, matched uniquely on NFL game and
play ID and checked against the NFL description. Read December 27, 2026.

The three December 30 games hold a snap ESPN placed on a goal line (311106023, 400554207) and
a second-half touchdown whose ESPN id follows the last snap of the game (400554207, 401671730).
Their oracle is nflverse yardline_100, ydstogo, epa and wpa.
