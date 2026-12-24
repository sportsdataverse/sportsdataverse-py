<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nfl_shield fixtures](#nfl_shield-fixtures)
  - [Phase 5 — player/team box fixtures](#phase-5--playerteam-box-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nfl_shield fixtures

Real Shield (`api.nfl.com`) `experience/v2/gamedetails/{uuid}?includeDriveChart=true`
payload bodies, gzipped verbatim (no trimming).

| file | game | phase | provenance |
|---|---|---|---|
| `2024_01_BAL_KC.json.gz` | 2024 wk1 BAL @ KC (final, 27-20) | `FINAL` | `nfl-raw` committed library `nfl/raw/2024/2024_01_BAL_KC.json` |
| `2026_02_DET_BUF_ingame_q2.json.gz` | 2026 wk2 DET @ BUF (TNF) | `INGAME` Q2 `00:05`, offset 262, 103 plays, **open drive** (`endedPlaySequenceNumber: null`) | live capture `2026-09-18T01:49:10Z`, snapshot 110/223 of `background-research/2026-09-16-nfl-shield-live/capture/data/401872932_DET_BUF` |
| `2026_02_DET_BUF_ingame_q4.json.gz` | 2026 wk2 DET @ BUF (TNF) | `INGAME` Q4 `15:00`, 143 plays, 99 of the Q2 snapshot's 103 plays byte-identical | same capture, snapshot 152/223, `2026-09-18T02:37:00Z` |
| `2026_01_CLE_JAX.json.gz` | 2026 wk1 CLE @ JAX (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2026/2026_01_CLE_JAX.json`; pairs with the ESPN summary `tests/nfl/fixtures/summary_401872922.json` for the adapter's finals-parity test |
| `2005_01_CIN_CLE.json.gz` | 2005 wk1 CIN @ CLE (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2005/2005_01_CIN_CLE.json`; the oldest-era adapter smoke (gamebook `CLV` abbreviation, no `specialTeamsPlayType`) |
| `2026_01_TB_CIN.json.gz` | 2026 wk1 TB @ CIN (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2026/2026_01_TB_CIN.json`; carries the two shapes the finals fixture does not — a try whose preceding row is the nullified attempt's `PENALTY` (the PAT-anchoring regression) and a strip-sack touchdown, typed 80 / `SFOP` (the scoring-end-state regression) |
| `2026_02_DET_BUF_ingame_open.json.gz` | 2026 wk2 DET @ BUF (TNF) | `INGAME` Q1, offset 26, 1 drive (**still open**), 13 real plays | same capture, snapshot 13/223, `2026-09-18T00:26:50Z`; the opening-drive state — every play lives in `drives.current` and `drives.previous` is empty |
| `2026_02_DET_BUF_pregame.json.gz` | 2026 wk2 DET @ BUF (TNF) | `PREGAME`, offset 3, 1 play (`GAME_START`) | same capture, snapshot 0/223, `2026-09-18T00:00:01Z` |
| `2015_01_DET_SD.json.gz` | 2015 wk1 DET @ SD (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2015/2015_01_DET_SD.json`; a relocated club (`SD`), a pick-six whose try falls between Shield's drive ranges (928 / 950 / 966), and the drive records the `drive_*` columns come from |
| `2015_01_DET_SD_nflverse.parquet` | the same game's nflverse rows | — | nflverse-data `pbp_2015.parquet` (downloaded 2026-10-26), 28 columns (© nflverse contributors, CC BY 4.0); an oracle for `test_matches_nflverse` |
| `2002_16_STL_SEA.json.gz` | 2002 wk16 STL @ SEA (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2002/2002_16_STL_SEA.json`; the 2001-2002 drive conventions (compound codes without the comma, `endedWithScore`, no transition for a clock-ended drive) and a relocated club |
| `2002_16_STL_SEA_nflverse.parquet` | the same game's nflverse rows | — | nflverse-data `pbp_2002.parquet` (downloaded 2026-10-26), 28 columns (© nflverse contributors, CC BY 4.0); an oracle for `test_matches_nflverse` |
| `2025_03_LA_PHI.json.gz` | 2025 wk3 LA @ PHI (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2025/2025_03_LA_PHI.json` (blob `fcdf1738`); play 3600, a blocked field goal the kicker recovers and throws, must stay `field_goal` (`test_play_type.py`) |
| `2025_02_SEA_PIT.json.gz` | 2025 wk2 SEA @ PIT (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2025/2025_02_SEA_PIT.json` (blob `dd7d51d5`); play 3686, a sack-fumble reversed to an incomplete pass with intentional grounding: Shield `PASS`, pinned as `pass` although nflverse's stale feed type makes it `no_play` |
| `2024_01_BAL_KC_nflverse.parquet` | `2024_01_BAL_KC`'s nflverse rows | — | nflverse-data `pbp_2024.parquet` via `load_nfl_pbp([2024])` (downloaded 2026-11-24), 110 columns: the play_by_play columns the Shield builder and `enrich_nfl_pbp` gained (stat-id flags, post-play score, yard line, feed times, description flags, `*_wp_post`, `play`, player aliases) and the nflverse inputs those steps read (© nflverse contributors, CC BY 4.0); the oracle for `test_nflverse_columns.py` |
| `2025_11_HOU_TEN.json.gz` | 2025 wk11 HOU @ TEN (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2025/2025_11_HOU_TEN.json` (blob `1b56b2ec`); three Shield `UNSPECIFIED` plays (312 an enforced no-play penalty, 1675 / 1699 penalties declined in punt formation with no stats): 312 `no_play`, the other two null, as in nflverse `pbp_2025` (`test_play_type.py`) |
| `2003_09_NO_TB.json.gz` | 2003 week 9 NO @ TB (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2003/2003_09_NO_TB.json` (blob `254fbc81`); play 582 is a turnover-on-downs note with a down and no possession team (`test_null_yards_and_margin.py`) |
| `2003_19_CAR_STL.json.gz` | 2003 divisional round CAR @ STL (final, double overtime) | `FINAL` | `nfl-raw` committed library `nfl/raw/2003/2003_19_CAR_STL.json` (blob `9538ae1e`); STL calls three timeouts in the first overtime period, so a postseason overtime holds three, not two (`test_overtime_timeouts.py`) |
| `2025_20_BUF_DEN.json.gz` | 2025 divisional round BUF @ DEN (final, overtime) | `FINAL` | `nfl-raw` committed library `nfl/raw/2025/2025_20_BUF_DEN.json` (blob `896cd18b`); BUF's third overtime timeout must leave 0 remaining, not -1 (`test_overtime_timeouts.py`) |
| `2024_17_DEN_CIN.json.gz` | 2024 wk17 DEN @ CIN (final, regular-season overtime) | `FINAL` | `nfl-raw` committed library `nfl/raw/2024/2024_17_DEN_CIN.json` (blob `4f4199f6`); a regular-season overtime starts each team at two timeouts (`test_overtime_timeouts.py`) |
| `1999_05_DAL_PHI.json.gz` | 1999 wk5 DAL @ PHI (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/1999/1999_05_DAL_PHI.json` (sha256 `a45a5f90c725…` unzipped); the older feed's clock without a leading zero, midfield as `MID`, `END GAME` as a quarter end (`test_old_feed.py`) |
| `2002_16_PHI_DAL.json.gz` | 2002 wk16 PHI @ DAL (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2002/2002_16_PHI_DAL.json` (sha256 `ebb216e7fdb2…` unzipped); kicks the feed leaves `UNSPECIFIED` / `PENALTY` / `FREE_KICK`, a kneel and a spike in the scorer's own words (`test_old_feed.py`) |
| `old_feed_nflverse.parquet` | the nflverse rows of `1999_05_DAL_PHI`, `2002_16_PHI_DAL`, `2002_16_STL_SEA` and `2003_19_CAR_STL` | — | nflverse-data `play_by_play_{1999,2002,2003}.parquet` (downloaded 2026-12-22; sha256 `dcf640fd…`, `eb60a9dc…`, `91359ac9…`), 12 columns (© nflverse contributors, CC BY 4.0); the oracle for `test_old_feed.py` |
| `2025_01_CAR_JAX.json.gz` | 2025 wk1 CAR @ JAX (final) | `FINAL` | `nfl-raw` committed library `nfl/raw/2025/2025_01_CAR_JAX.json` (blob `ed13dd17`); every dynamic-kickoff statId kind: a kick short of the landing zone (421, play 2190), two landing-zone touchbacks (422/424, plays 2131 and 3534) and an end-zone touchback to the 35 (426/427, play 4082) (`test_dynamic_kickoff.py`) |

The four `2026_02_DET_BUF` files are the live-path fixtures: the Q2 in-progress one exercises
open-drive possession, the held-back game-outcome columns, the current-situation row
and the provisional tail; the pregame one exercises the degenerate 1-row payload; the
Q4 one is the *later* snapshot of the same game, so the pair pins the prefix invariant
(the parser is a pure function of the payload prefix) inside CI — the 223-snapshot
sweep that measured it lives outside the repo and CI never runs it.

Shield revises a play's `playDescription` / `stats` / yardage after the snap, up to ~11
plays back, so the invariant can only be asserted for plays whose **raw payload object**
is unchanged between the two snapshots; `test_prefix_invariant_across_two_snapshots`
selects exactly those.

## Phase 5 — player/team box fixtures

| file | what | source |
|---|---|---|
| `2026_01_TB_CIN_playerstats.json.gz` | Shield `GET /football/v2/stats/live/player-statistics/a8fc106b-…` for the same 2026 wk1 TB @ CIN final | fetched with the anonymous device token; **trimmed** by dropping every stat key whose value is `0` for that player (`box._n` defaults a missing key to 0, so the trim is lossless) |
| `2026_01_TB_CIN_teamstats.json.gz` | Shield `GET /football/v2/stats/live/team-statistics/a8fc106b-…`, same game | same fetch, untrimmed (5 KB) |
| `players_crosswalk_slice.json.gz` | `gsis_id -> [espn_id, full_name]` for the 63 players in that game | the slice of `nfl_players_crosswalk()` (nflverse players master) this fixture needs, so `test_box.py` exercises the real id join with **no network read** and without the circularity of taking the ids from ESPN's own box |
| `../../nfl/fixtures/box_401872925_espn_trimmed.json.gz` | ESPN's own `boxscore` for the same game | `nfl-raw` `nfl/espn/raw/2026/401872925.json.gz`, trimmed to `{"boxscore": …}` |

`2026_01_CLE_JAX` is deliberately **not** the Phase 5 fixture: its Shield player-statistics
route 404s (the one game of 41 probed that does), which is why the box is fail-open per route.
