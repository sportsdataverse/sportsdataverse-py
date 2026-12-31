<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Basketball-Reference ids for nba.com players (`nba_bbref_player_ids.csv`)](#basketball-reference-ids-for-nbacom-players-nba_bbref_player_idscsv)
  - [Coverage](#coverage)
  - [Ids left empty](#ids-left-empty)
  - [Weak spots](#weak-spots)
  - [Refreshing](#refreshing)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Basketball-Reference ids for nba.com players (`nba_bbref_player_ids.csv`)

`nba_bbref_player_ids()` reads this file: one row per nba.com player id with that player's Basketball-Reference id.

The source is `mapping_nba_ids/mapping_nba_ids.csv` of
[shufinskiy/sport_analytics_tools](https://github.com/shufinskiy/sport_analytics_tools) (Apache-2.0, see `NOTICE`),
at commit `80ffe5021b269f568544eeadb4e0a8e84a25289f`. The list itself stops in December 2024. It was changed here: only
the ids and nba.com's name are kept, and the ids listed below were removed. The file has no Basketball-Reference
statistics, and nothing was requested from that site to make it.

| Column | Meaning |
|---|---|
| `player_id` | nba.com player id. |
| `player_name` | nba.com's name for the player. |
| `bbref_player_id` | Basketball-Reference player id, empty when not known. No id appears twice. |
| `match_method` | `by_name`: the source matched the two sites' names. `by_hand`: its author typed the id in. `unresolved`: no id. |
| `note` | Why the id is empty. |

## Coverage

5,008 players, 4,990 with an id (4,961 `by_name`, 29 `by_hand`). Of the 2,927 players in the published NBA game logs
from 1996-97 to 2026-27, 2,734 have one. Everyone who first played before 2025-01-10 is on the list. The 187 who came
later are not: 20 from 2024-25, 100 from 2025-26 and 67 from 2026-27. Their ids are not guessed: the number at the end
of an id cannot be worked out from the name.

## Ids left empty

**Nine ids the source gives to two players.** Published rosters and game logs decide six:

| Id | Kept for | Left empty |
|---|---|---|
| `johnsda08` | 1630525 David Johnson, 2021-22 | 77139 David Johnson, an early player: `johnsda04` first played in 2017-18 |
| `ricegl01` | 779 Glen Rice, born 1967 | 203318 Glen Rice, born 1991 |
| `smithst03` | 200848 Steven Smith, 2006-07 | 120 Steven Smith, 1996-97 to 2004-05: `smithst02` played in 1996-97 too, so `03` came later |
| `ndiayma01` | 1823 Makhtar N'diaye, 1998-99 | 1626122, a second id with no game |
| `willina01` | 78561 Nate Williams, an early player | 1631466 Nate Williams, who first played in 2022-23 |
| `davisdw01` | 76521 "Double D" (Dwight) Davis | 76522 Edward Davis |

The other three pairs played before the published files start (1996-97), so both players are empty: `davisch01`
(76518, 76519), `joneswi01` (77202, 77203) and `smithbi01` (78207, 78209).

**Five players paired with someone else:** 1641740 Jaylen Clark (the source gives Dick Clark's id), 201195 Herbert
Hill (Simmie Hill), 1641817 Anton Watson (Bobby Watson), 202364 Da'Sean Butler (Mike Butler) and 1631171 Justin Lewis
(Mike Lewis).

**One player the source has no id for:** 1642357 David Jones Garcia.

## Weak spots

- `by_name` is a match on names. Every pair whose two names differ was read, and players whose ids share their letters
  were checked against first seasons: in the published game logs 102 of 103 neighbors are in order, and the
  exception (Bogdan and Bojan Bogdanović) is right. Two players with the same name before 1996-97 could still be swapped.
- The 29 `by_hand` ids were not in the source's own list of Basketball-Reference players, so nothing confirms them. Many
  of these players never played an NBA game.

## Refreshing

Read the source's new file, set `COMMIT` and `SHA256` in `tools/build_nba_bbref_player_ids.py`, review its
`UNRESOLVED` table, run the script, then `uv run pytest tests/nba/test_nba_bbref_player_ids.py`.
