<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Stale-score fixtures](#stale-score-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Stale-score fixtures

Real released plays, team boxes and player boxes of eleven college games whose running score falls: seven
where ESPN writes a row after a score with the pre-score total (a stale score) and the next row, often the
other team's, restores it, and four more (below). Cut 2026-11-30 from the hoopR / wehoop data releases
(`mbb_pbp_2025`, `mbb_pbp_2026`, `wbb_pbp_2025`, `wbb_pbp_2026` and their boxes). The plays keep the columns `team_game_splits` reads after `shot_coordinates` (the period clock, the
coordinates, the scores and the event fields); sorted by `game_play_number`.

These are the team-games where `team_game_splits` summed the raw score changes of a possession and so lost the
restored points, which put its `second_chance_pts` below the second-chance `sc_pts` (the second-chance spec's
gate I6). `tests/nba/test_nba_game_splits.py` checks that a possession scores the rises of the side's kept
score instead (`test_a_stale_score_row_keeps_the_possession_points`), and that every split of all eleven games
stays sane (`test_a_falling_score_keeps_every_split_sane`).

| League | Game | Season | Team | Stale rows (play: offense score) |
|---|---|---|---|---|
| WBB | 401823988 | 2025-26 | 2272 | 188 free throw 31; 189 team rebound 30; 190 restores 31 |
| WBB | 401724048 | 2024-25 | 269 | 17 free throw 7; 18 layup 6; 19 restores 7 |
| MBB | 401714381 | 2024-25 | 28 | 124 free throw 34; 127 substitution 33; 129 restores 34 |
| MBB | 401723745 | 2024-25 | 2428 | 258 layup 42; 259 foul 40; 260 restores 42 |
| MBB | 401724356 | 2024-25 | 2230 | 258 free throw 44; 259 foul 42; 260 free throw 43; 261 restores 44 |
| MBB | 401724804 | 2024-25 | 221 | 244 free throw 39; 245 foul 37; 246 free throw 38; 247 restores 39 |
| MBB | 401725561 | 2024-25 | 202 | 159 jumper 32; 160 team rebound 30; 161 restores 32 |

The other four:

| League | Game | Season | What the score does |
|---|---|---|---|
| MBB | 401829458 | 2025-26 | the sides' scores are swapped until play 104 (9-21, then 21-9) |
| MBB | 401824858 | 2025-26 | the sides' scores are swapped until play 31 (5-10, then 10-5) |
| MBB | 401827664 | 2025-26 | team 277's free throw at play 411 (56) goes back to 55 |
| WBB | 401820862 | 2025-26 | many stale rows (the raw changes gave a -4 `second_chance_pts`) |
