# HockeyTech games with their box scores

Seventeen finished games, one gzipped JSON each (`{league}_{game_id}.json.gz`), saved live on 2026-12-24 by `_capture.py`
through `hockeytech_api`. `tests/hockeytech/test_shot_tables.py` builds the shot, team and goalie tables from the
play-by-play and compares them with the box score; `test_strength.py` replays the penalties of four of them.

| key | feed | what is kept |
|---|---|---|
| `pbp` | `statviewfeed` / `gameCenterPlayByPlay` | every play; birth dates and portrait links dropped |
| `summary` | `gc` / `gamesummary` | the date, season, team ids and team names `enrich_pbp` reads |
| `box` | `gc` / `gamesummary` | `goalies` (each stint), `shotsByPeriod`, `goalsByPeriod`, `penaltyshots`, `shootout` |

| league | game | why |
|---|---|---|
| AHL | 1028742 | penalty shot, short-handed goal, empty-net goal |
| AHL | 1027826 | overtime goal |
| AHL | 1028197 | shootout |
| AHL | 1027696 | 2025 playoffs, three overtimes |
| AHL | 1027260 | no goals until the shootout |
| AHL | 1027384 | a goalie called off early and put back, for 3,211 seconds in all |
| AHL | 1027461 | a regular-season overtime goal at five against four, after two overlapping minors |
| OHL | 28211 | a goalie in for 13 seconds, both changes at one second |
| OHL | 28288 | overtime goal |
| OHL | 28455 | shootout, two penalty shots, one wide |
| OHL | 28209 | a goalie whose shots carry another id than the goalie changes |
| QMJHL | 31937, 31961, 31944 | regulation, overtime goal, shootout |
| ECHL | 24320, 25334, 24823 | regulation, overtime goal, shootout after a seven-minute overtime |
