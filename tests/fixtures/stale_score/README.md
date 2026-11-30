<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Stale-score fixtures](#stale-score-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Stale-score fixtures

Real released plays, team boxes and player boxes of the seven college games where ESPN writes a row after a
score with the pre-score total (a stale score) and the next row, often the other team's, restores it. Cut
2026-11-30 from the hoopR / wehoop data releases (`mbb_pbp_2025`, `wbb_pbp_2025`, `wbb_pbp_2026` and their
boxes). The plays keep the columns `team_game_splits` reads after `shot_coordinates` (the period clock, the
coordinates, the scores and the event fields); sorted by `game_play_number`.

These are the team-games where `team_game_splits` summed the raw score changes of a possession and so lost the
restored points, which put its `second_chance_pts` below the second-chance `sc_pts` (the second-chance spec's
gate I6). `tests/nba/test_nba_game_splits.py::test_a_stale_score_row_keeps_the_possession_points` checks that
a possession scores the running high instead.

| League | Game | Season | Team | Stale rows (play: offense score) |
|---|---|---|---|---|
| WBB | 401823988 | 2025-26 | 2272 | 188 free throw 31; 189 team rebound 30; 190 restores 31 |
| WBB | 401724048 | 2024-25 | 269 | 17 free throw 7; 18 layup 6; 19 restores 7 |
| MBB | 401714381 | 2024-25 | 28 | 124 free throw 34; 127 substitution 33; 129 restores 34 |
| MBB | 401723745 | 2024-25 | 2428 | 258 layup 42; 259 foul 40; 260 restores 42 |
| MBB | 401724356 | 2024-25 | 2230 | 258 free throw 44; 259 foul 42; 260 free throw 43; 261 restores 44 |
| MBB | 401724804 | 2024-25 | 221 | 244 free throw 39; 245 foul 37; 246 free throw 38; 247 restores 39 |
| MBB | 401725561 | 2024-25 | 202 | 159 jumper 32; 160 team rebound 30; 161 restores 32 |
