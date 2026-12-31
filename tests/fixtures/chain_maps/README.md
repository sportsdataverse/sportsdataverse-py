<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Chain-map fixtures](#chain-map-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Chain-map fixtures

Two real games per league (and one NFL division's season series), one from an early season and one from a late one, cut from the published release files on
2026-12-22. Each file keeps only the columns `analytics.chain_maps` reads. Every game is the first game id of its season.

| files | release tags | games | final scores added together |
|---|---|---|---|
| `nba_pbp`, `nba_poss` | `nba_stats_pbp`, `nba_stats_possessions` | 0029600001 (1996-97), 0022500001 (2025-26) | 205, 249 |
| `wnba_pbp`, `wnba_poss` | `wnba_stats_pbp`, `wnba_stats_possessions` | 1029700001 (1997), 1022600001 (2026) | 124, 181 |
| `wnba_unlocated_pbp`, `wnba_unlocated_poss` | the same two, fetched 2026-12-23 | 1029700012 (1997), the game with the most shots filed at `(0, 0)` that were not at the rim (48 of 69); its play-by-play also keeps `x_legacy`, `y_legacy` and `sub_type` | not checked |
| `mbb_pbp` | `ncaa_mbb_pbp` | 1733866 (2011-12), 6388769 (2025-26) | 113, 164 |
| `wbb_pbp` | `ncaa_wbb_pbp` | 805021 (2011-12), 6387146 (2025-26) | 142, 133 |
| `nfl_pbp` | `espn_nfl_pbp` | 230904028 (2003), 401772510 (2025) | 29, 44 |
| `nfl_division_pbp` | `espn_nfl_pbp`, fetched 2026-12-31 | the 12 regular-season games Denver, Kansas City, Las Vegas and the Los Angeles Chargers played against each other in 2025 (six per team), for the opponent adjustment | not checked |
| `cfb_pbp` | `espn_cfb_pbp` | 282410024 (2008), 401752665 (2025) | 64, 48 |
| `nhl_pbp` | `nhl_pbp_full` | 2011020001 (2011-12), 2025020001 (2025-26) | 3, 5 |
| `mlb_pbp`, `mlb_pitches` | `mlb_pbp`, `mlb_pitches` | 208913 (1995), 822678 (2026) | 15, 8 |
| `mlb_made_up_pbp`, `mlb_made_up_pitches` | the same two, fetched 2026-12-26 | 480 (1999), 16 innings; `is_placeholder` marks the pitches of 63 of its 147 plate appearances, all late in the game, more than in any other 1999 game | not checked |

Where the final comes from: the team box or schedule release for the NHL and MLB; the feed's own scoreboard for the rest.
The unit counts in the test are what the module gave on the day; the NBA count is also checked against
`count_as_possession`, and shots, threes, turnovers, punts and field goals against the raw rows.

`nhl_teammate_blocks.csv` contains all six teammate blocks from the
[official 2025020001 play-by-play](https://api-web.nhle.com/v1/gamecenter/2025020001/play-by-play)
read on 2026-12-23, in event order. The NHL lists Florida (13) at home
and Chicago (16) away. The shooter and blocker team IDs come from
`rosterSpots` for the two player IDs in each event. The owner is
`details.eventOwnerTeamId`. The parquet holds both games as the release files
have them from 2026-12-24 on, with the same owner; in earlier files the other
team owned these six blocks.
