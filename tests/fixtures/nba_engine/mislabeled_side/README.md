<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [A row filed under the wrong side (1996-97)](#a-row-filed-under-the-wrong-side-1996-97)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# A row filed under the wrong side (1996-97)

Real rows, not edited: two games of the `nba_stats_pbp` and `nba_stats_schedules`
sportsdataverse-data releases, read 2026-12-02 and written with zstd level 19.

| File | Rows | Source | Kept |
|---|---:|---|---|
| `pbp_1997.parquet` | 942 | `nba_play_by_play_1997` (1996-97) | Every column of games `0029600879` and `0029600880`. |
| `schedule_1997.parquet` | 2 | `nba_schedule_1997` | `game_id, season, season_type, home_team_id, away_team_id, home_pts, away_pts` and the two abbreviations. |

`0029600879` MIA @ CHH (final 82-76): the feed files action 133, `Askins STEAL (1 STL)` (2nd
quarter, 7:27), a Heat row, under `location='h'`. The home side then carries two team ids (207 Hornets
rows, 1 Heat row). The engine took the first of them, the Heat, as home as well as away, so the
published `nba_stats_possessions` has 157 possessions, every one credited to the Heat. Across every published
NBA (1997-2027) and WNBA (1997-2026) play-by-play season it is the only game whose sides carry more
than one team.

`0029600880` VAN @ TOR (81-77), the same night, has clean sides and is the control.

With the fix the game has 178 possessions, 89 per team, and each team's made-shot points equal the final
(`tests/nba/test_nba_possessions.py::test_a_row_filed_under_the_wrong_side_does_not_pick_the_teams`).
