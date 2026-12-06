<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Rotation actor-sub fixtures](#rotation-actor-sub-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Rotation actor-sub fixtures

Raw `playbyplayv3` and `gamerotation` payloads (gzipped, unmodified) for three games where a free-throw
shooter's own substitution comes after his free throws at the same clock, and a teammate's substitution at
that clock comes before them. The rotation engine's team-wide boundary rule took the shooter off the floor
for his own free throws. Used by `test_rotation_keeps_the_shooter_on_court_until_his_own_sub` and its two
companions in `tests/nba/test_nba_lineups.py`.

| Game | League | Rows | Source |
|---|---|---|---|
| `0022400832` | NBA (`00`) | Allen, 4th 0:05.4, free throw 2 of 2 (action 697); own sub at action 704 | `hoopR-nba-stats-raw`, season 2025 |
| `0021900505` | NBA (`00`) | Payton, 3rd 3:59, free throws (420, 427); own sub at 431. The rotation writes `Bullock Jr.` | `hoopR-nba-stats-raw`, season 2020 |
| `1021800054` | WNBA (`10`) | Sanders, 1st 5:16, free throws (55, 61); own sub at 62 | `wehoop-wnba-stats-raw`, season 2018 |
| `0021600342` | NBA (`00`) | Aldrich, 4th 4:02, free throws (445, 447) after `SUB: Aldrich FOR Payne` (444); Payne back in and out again (492, 493) with an ejection row (495). Used by `test_rotation_does_not_keep_a_player_whose_own_sub_already_came` | `hoopR-nba-stats-raw`, season 2017 |

Copied from the SportsDataverse raw stores (`nba_stats/json/<endpoint>/<season>/<game_id>.json`,
`wnba_stats/json/<endpoint>/<season>/<game_id>.json`) on 2026-12-06 and compressed with `gzip -9 -n`.
These games came from the 2026-12 basketball pbp republish pre-flight, where they were
among the games whose lineups got worse under the new event order.
