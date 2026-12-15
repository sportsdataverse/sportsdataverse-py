<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball box-parity fixtures](#basketball-box-parity-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Basketball box-parity fixtures

Real rows for `tests/contracts/test_boxscore_parity_bball.py`, cut on 2026-12-15 from the published
`sportsdataverse/sportsdataverse-data` releases (assets updated 2026-12-11 to 2026-12-12). Each league has its
plays (`<league>_pbp.parquet`, every column of `play_by_play_2026.parquet`), its ESPN team box
(`<league>_team_box.parquet`, `team_box_2026.parquet`) and player box (`<league>_player_box.parquet`,
`player_box_2026.parquet`), filtered to two ESPN game ids, unchanged otherwise.

| file prefix | release tags | ESPN game ids | why these games |
|---|---|---|---|
| `nba` | `espn_nba_pbp`, `espn_nba_team_boxscores`, `espn_nba_player_boxscores` | 401810985, 401810649 | 401810985 has two missed "Heave Jump Shot" plays (DEN's FGA matches only because the splits drop them) and SAS is +1 FGA against ESPN's box; 401810649 is -1 FGA (team 1) |
| `wnba` | `espn_wnba_pbp`, `espn_wnba_team_boxscores`, `espn_wnba_player_boxscores` | 401857099, 401856954 | +1 FGA / 3PA (team 8); one assisted make short of the box's assists |
| `mbb` | `espn_mens_college_basketball_pbp`, `..._team_boxscores`, `..._player_boxscores` | 401823340, 401804860 | 401823340: team 3155's plays carry no text or athlete ids (its players' points, shots and rebounds are lost); 401804860: assisted makes vs assists |
| `wbb` | `espn_womens_college_basketball_pbp`, `..._team_boxscores`, `..._player_boxscores` | 401806600, 401805000 | 401806600: the pbp repeats plays (22 duplicated rows), FGM 33 / 25 vs the box's 25 / 20; 401805000: assisted makes vs assists |

Every game id is in the check's graded sample (`game_id % SAMPLE_EVERY[league] == 0`). To re-cut, download the
2026 season assets of the tags above and filter each to the listed `game_id` values (zstd level 22).
