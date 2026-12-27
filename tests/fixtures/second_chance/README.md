<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Second-chance fixtures](#second-chance-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Second-chance fixtures

Real released plays, team boxes and player boxes for the second-chance stats
(`sportsdataverse/nba/nba_second_chance.py`, item ACC-2026-0080), two or three games per league, cut 2026-11-30 from
the hoopR / wehoop data releases (the game story's cached pilot seasons; no held-out season). The plays keep the
columns the count reads plus the clock text and `score_value`; sorted by `game_play_number`.

| League | Game | Season | Why |
|---|---|---|---|
| NBA | 401616465 (CHI 111, CHA 100) | 2023-24 | the game story's hand-counted game (CHI 16, CHA 12); stale repeats dip the running score; `points_attempted` empty on every play, so it also keeps the release's `coordinate_x_raw` / `coordinate_y_raw` |
| NBA | 401703371 (DET, MIA; OT) | 2024-25 | first 2024-25 regular-season overtime game by `game_id` |
| WNBA | 401620350 | 2024 | named by the spec |
| WNBA | 401620226 (OT) | 2024 | first 2024 regular-season overtime game by `game_id` |
| MBB | 401721104 | 2024-25 | named by the spec |
| MBB | 401700195 (OT) | 2024-25 | first 2024-25 overtime game by `game_id` |
| WBB | 401724564 (UNC at Miami) | 2024-25 | the game story's hand-counted game (UNC 15, Miami 10); no `points_attempted` column |
| WBB | 401718040 | 2024-25 | named by the spec |
| WBB | 401700493 (OT) | 2024-25 | first 2024-25 overtime game by `game_id` (WBB plays quarters: a fifth period) |

`hand_counts.yaml` holds, per game, every team's and every player's (`<team_id>_<athlete_id>`) second-chance
counts, and the plays (`game_play_number`) that cover each edge case the spec lists. It was written by
`reference_count.py`, a row-by-row walk written from the spec's rules that shares no code with the module, and
committed before the module was run on these games. Two games were also counted by eye: the NBA and WBB game-story
games (every team count, from the plays), and the edge cases of 401703371 (three offensive rebounds then a make and
an and-one free throw, plays 215-222; a team rebound at 0.0, 332; a dead-ball team rebound between free throws in
overtime, 467).

Coverage (every case in at least one game): putback or tip make, and-one free throw on a second-chance make, free
throws by the offensive rebounder, an offensive rebound of a missed last free throw, a team offensive rebound, two
or more offensive rebounds in a possession, an assisted second-chance make, a second-chance play in overtime, a
dead-ball team rebound between free throws (opens no window) and a rebound at 0.0 (opens no window).

`mbb_401700233_pbp.parquet` (2024-25 MBB, pilot season) was added after the pilot run found college feeds that
mark every free throw `shooting_play` false (332 of 6,136 MBB 2024-25 games): a free throw is read by its play type,
so it names the offense, the dead-ball team rebound between two free throws (play 119) opens no window and only
2348's free throws after a real offensive rebound (360, 361) count. It has no reference count in `hand_counts.yaml`;
its test compares the module with `reference_count.py`'s walk and the splits' free throws with the official box.

`nba_401810108_pbp.parquet` (2025-26 NBA, cut 2026-11-30 from the hoopR release) guards the period boundary: the
Lakers' second quarter ends on an offensive rebound (254), and Austin Reaves' technical free throw before the
third quarter's first play that names an offense (257) belongs to no possession. Its test compares the module
with `reference_count.py`'s walk.

`wbb_260402633_pbp.parquet` (LSU at Tennessee, February 9, 2006; cut 2026-12-25 from the wehoop release) lists no
turnover, like every college game through 2007-08. Counted by eye from its 31 rebounds of a side's own miss: LSU 9
second-chance points on 3 free throws, Tennessee 20 on 1. ESPN calls a side's team rebound of its own miss
"Defensive" there ("Tennessee Defensive Rebound", 142); it is an offensive rebound all the same.

`mbb_280040302_pbp.parquet` (UC Davis at UC Riverside, 2007-08) and `wbb_290170041_pbp.parquet` (Syracuse at
Connecticut, 2008-09), cut 2026-12-26 from the hoopR and wehoop releases, each have technical free throws called
after a second-chance basket: UC Davis scores at 7:42 and shoots four at 7:03 (206-209), Connecticut scores at 3:13
and shoots two at 2:44 (120, 121). None counts (NM-0873). Every second-chance point counted by eye: UC Riverside 12,
UC Davis 13; Connecticut 28, Syracuse 8.

`reference_count.py` reads a free throw by its play type and ends a possession with its period since the
second-chance fix of 2026-11-30 (hoopR#290's review); re-run on the nine games it writes the same `hand_counts.yaml`.
