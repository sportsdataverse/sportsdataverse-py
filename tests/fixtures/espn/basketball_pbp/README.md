<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ESPN basketball pbp fixtures](#espn-basketball-pbp-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ESPN basketball pbp fixtures

Real ESPN Site v2 `summary` payloads, copied verbatim (2026-10-05) from the
raw stores the hoopR / wehoop pbp releases are built from
(`<lg>/json/raw/<game_id>.json`, the `espn_<lg>_pbp(raw=True)` shape). Used by
`tests/test_basketball_pbp_offline.py` and `tests/validation/test_basketball_{clock_seconds,coordinates}.py`.

`tests/test_basketball_pbp_offline.py`; the 2026-10-12 rows below are live
`espn_<lg>_pbp(raw=True)` captures used by `tests/nba/test_nba_game_page_leagues.py`. Game dates are the US Eastern local date (ESPN's
header time is UTC, so a night game can carry the next day's UTC date).

`final/` holds stored finals (`<lg>/json/final/<game_id>.json`, plays already processed), not
raw captures. They live apart because `tests/basketball/test_sources.py` runs every top-level
`*.json.gz` here through the raw-summary contract and the ESPN dispatch.

| File | Source | Why |
|---|---|---|
| `mbb_401856600.json.gz` | hoopR-mbb-raw, 2026 national championship CONN @ MICH | one pickcenter provider (DraftKings MICH -6.5); a RegularTimeOut |
| `mbb_401830342.json.gz` | hoopR-mbb-raw, 2025-11-15 UTU @ MVSU, double overtime | 2OT end-of-period seconds; RegularTimeOut |
| `nba_401910002.json.gz` | live `espn_nba_pbp(raw=True)`-shape capture of the Site v2 summary, 2026-11-19 (one request), 2026-11-17 NY @ TOR, gzipped, untrimmed | Mikal Bridges' missed "Heave Jump Shot" (Q2, 0.1 left): the official box leaves it out of FGA / 3PA, so the splits must too |
| `nba_260312029.json.gz` | hoopR-nba-raw, 2006-03-12 PHI @ MEM | "Memphis ... timeout" contains "phi" (team-name substring match) |
| `published_coordinates.parquet` | the released pbp parquet of each captured game, from the local data-repo checkouts on 2026-10-12: hoopR-nba-data `nba/pbp/parquet/play_by_play_{2006,2024}.parquet` (545f0e9a, d15bb9ce), wehoop-wnba-data `wnba/pbp/parquet/play_by_play_{2017,2024}.parquet` (8fea183e), hoopR-mbb-data `mbb/pbp/parquet/play_by_play_{2026,2024}.parquet` (f24a256d, 013176f8), wehoop-wbb-data `wbb/pbp/parquet/play_by_play_2024.parquet` (6cb2cb4a); columns `league`, `game_id`, `id` (Int64) and `coordinate_{x,y}{,_raw}` (Float64), 3,304 rows, games 260312029 401585607 400927398 401726992 401830342 401856600 401638645 401637613 | the CI oracle for the hoopR / wehoop coordinate transform (R844-8); equal row for row except the MBB / WBB free throws R844-3 moves onto the line |
| `wbb_400509734.json.gz` | wehoop-wbb-raw `wbb/json/raw/400509734.json` at f6e7d5dc34 (captured 2023-04-09), 2013-11-08 ARIZ @ IONA, gzipped, plays untrimmed | 2013-14 halves era (two 20:00 halves) plus an overtime; ESPN ships no coordinates that season (R841-2) |
| `wnba_400927398.json.gz` | wehoop-wnba-raw, 2017-05-14 CHI @ MIN | two team timeouts whose text names no team (" Full timeout") |
| `pickcenter.json` | the `pickcenter` arrays of mbb 401856600 / 400766104 / 400587253 / 330582427 / 401364342, nba 401809238 / 400578293 / 401430219, wnba 401320565, wbb 401468165 | one provider; several providers (401364342: teamrankings and Caesars disagree); a lone record-only entry with no spread; a record-only row sorting ahead of consensus (330582427, 401430219) |
| `nba_401766458.json.gz` | hoopR-nba-raw @ 1fa774d21de, 2025-04-15 ATL @ ORL play-in | Cole Anthony's technical FT keyed late (seq 738, array index 438): ESPN's rows from seq 658 on are never re-based, last row 119-95 vs official 120-95 |
| `nba_400829116.json.gz` | hoopR-nba-raw @ 2db1b380436, 2015-16 regular season | every scoring free throw ships `scoreValue: 0`; ESPN's running score dips 7 times and ends 112-105 vs official 114-105 |
| `nba_401704638.json.gz` | hoopR-nba-raw @ 1fa774d21de, 2024-25 regular season | the scoring plays sum to 104-139 against an official 104-140: the rebuild must be rejected |
| `wnba_240618004.json.gz` | wehoop-wnba-raw @ 9bc2a03e0, 2004-06-18, two halves | ESPN's score falls once and ends 61-69 vs official 63-69; 245 rows short |
| `mbb_401829435.json.gz` | live Site v2 `mens-college-basketball/summary?event=401829435` captured 2026-11-30 (one request), 2025-12-15 BRYN @ SAM (51-106), gzipped, untrimmed | a make credited to no shooter, "team  makes 23-foot three point jumper (Derek Curtis assists)", ships the assister alone in slot 1 (`tests/test_espn_basketball_roles.py`) |
| `mbb_401829457.json.gz` | hoopR-mbb-raw @ 11e4542f967, 2025-11-23 CCU vs UND, neutral site | every ESPN row carries the header away team's score in `homeScore` (ends 75-58; official UND home 58, CCU 75) |
| `wbb_400550784.json.gz` | wehoop-wbb-raw @ f6e7d5dc342, 2013-14, two halves | the last two rows were never re-based: ESPN ends 52-54, official 54-56 |
| `wnba_250603003.json.gz` | `espn_wnba_pbp(250603003, raw=True)` captured 2026-10-12, 2005-06-03 NYL @ TUL | WNBA halves era (`format.regulation.periods` 2); one OT (period 3); End Period tied 54-54 at period 2; no pickcenter; not neutral |
| `wbb_293170052.json.gz` | `espn_wbb_pbp(293170052, raw=True)` captured 2026-10-12, 2009-11-13 UNF @ FSU | WBB 2010 halves; box turnovers only under `teamTurnovers` (FSU 23 / UNF 28; `turnovers` and `totalTurnovers` 0); not neutral |
| `wbb_273130043.json.gz` | `espn_wbb_pbp(273130043, raw=True)` captured 2026-10-12, 2007-11-09 STAN @ YALE | WBB 2008 halves; no turnovers under any box key (all 0) |
| `mbb_401812161.json.gz` | `espn_mbb_pbp(401812161, raw=True)` captured 2026-10-12, 2026-02-19 UVM @ UMBC | MBB non-neutral conference game, regulation (max period 2), one pickcenter provider |
| `nba_game_page_golden.json` | `nba_game_page.game_page_frames` output on `summary_nba.json` (league_id "00") and `summary_wnba.json` ("10") at e4894f0817, written before the league generalization | NBA/WNBA byte-identity gate of the league generalization |
| `mbb_401828345.json.gz` | `espn_mbb_pbp(401828345, raw=True)` captured 2026-10-12, 2025-12-31 GMU @ LAS | D12: GMU (2244) committed no turnover (box 0 under `turnovers`, `totalTurnovers`, `teamTurnovers`; no turnover play for 2244); LAS 4. A college 0 after 2009 stays 0 |
| `wbb_283430164.json.gz` | wehoop-wbb-raw @ f6e7d5dc342 (`wbb/json/raw/283430164.json`), copied 2026-10-12, 2008-12-08 UGA @ RUTG, season 2009 | F2: both teams 0 under `turnovers`, `teamTurnovers` and `totalTurnovers` while the plays log 13 RUTG / 10 UGA turnovers: a WBB game total below 5 is "not recorded" (null) in any season |
| `wbb_290232368.json.gz` | wehoop-wbb-raw @ f6e7d5dc342 (`wbb/json/raw/290232368.json`), copied 2026-10-12, 2009-01-23 FAIR @ MRST, season 2009, one OT | F2 re-ruling: game total 1 (FAIR 0 under every key; MRST 1 under `teamTurnovers`) while the plays log 12 FAIR / 16 MRST turnovers: a WBB game total below 5 is "not recorded" (null) |
| `wbb_401364640.json.gz` | wehoop-wbb-raw @ f6e7d5dc342 (`wbb/json/raw/401364640.json`), copied 2026-10-12, 2022-01-15 BOIS @ SDSU | genuine low turnover total 8 (BOIS 2, SDSU 6; the plays agree): at or above the threshold of 5, so the counts stay |
| `final/mbb_final_401808271.json.gz` | hoopR-mbb-raw @ 11e4542f967 (`mbb/json/final/401808271.json`), the stored final trimmed to `header`, `plays` and `pickcenter`, copied 2026-11-04 | #1088: the plays bake `gameSpread` 2.5 / `gameSpreadAvailable` False while `pickcenter` has DraftKings TENN (home) -5.5 |
| `final/wbb_final_401513491.json.gz` | wehoop-wbb-raw @ 7e1c8026cd0 (`wbb/json/final/401513491.json`), trimmed the same way, copied 2026-11-04 | #1088: baked 2.5 / unavailable; `pickcenter` home -2.5 |
| `final/wnba_final_401230795.json.gz` | wehoop-wnba-raw @ 74eadad88 (`wnba/json/final/401230795.json`), trimmed the same way, copied 2026-11-04 | #1088: baked 2.5 / unavailable; `pickcenter` away favored by 8 |
| `final/nba_final_400578320.json.gz` | hoopR-nba-raw @ 95bb2c4ee43 (`nba/json/final/400578320.json`), trimmed the same way, copied 2026-11-04 | #1088: baked 2.5 / unavailable; `pickcenter` home -3 |
| `final/wbb_final_400995120.json.gz` | wehoop-wbb-raw @ f6e7d5dc342 (`wbb/json/final/400995120.json`), trimmed the same way, copied 2026-11-04 | #1088 / #1044: baked 2.5 / unavailable and no spread in `pickcenter`: the line stays null |
| `final/nba_final_400578460.json.gz` | hoopR-nba-raw @ f207f637fed (`nba/json/final/400578460.json`), trimmed to `header`, `plays` and `pickcenter`, copied 2026-12-03, 2014-15 regular season | ESPN order repairs (`tests/test_espn_bb_order_repairs.py`): R1, the and-one layup keyed after its free throw (Q3 5:45, behind a "Shooting Block" foul), and R2, three putback rebounds keyed after their basket |
| `final/mbb_final_401574445.json.gz` | hoopR-mbb-raw @ 637f17a049f (`mbb/json/final/401574445.json`), trimmed the same way, copied 2026-12-03, 2023-24 | R1: offensive rebound, foul, free throw, then the shooter's own layup (2nd half 8:38) |
| `final/wbb_final_401588218.json.gz` | wehoop-wbb-raw @ 4a60fd2c2ce (`wbb/json/final/401588218.json`), trimmed the same way, copied 2026-12-03, 2023-24 | an R1 pattern (3rd 9:48) in a game that keeps ESPN's posted scores (`score_source` `espn`): the builder leaves it in array order, since moving the basket would make the posted score dip |
| `final/mbb_final_401582162.json.gz` | hoopR-mbb-raw @ 39c36d3e5ee (`mbb/json/final/401582162.json`), trimmed to `header`, `plays` and `pickcenter`, copied 2026-12-03, 2023-24 | ESPN order repairs: an and-one already in order (1st half 18:56: layup, foul, free throw), then a turnover, a steal and the same shooter's second layup at the tick; R1 must not move that second basket |
| `final/wbb_final_401582323.json.gz` | wehoop-wbb-raw @ cca99fa2380 (`wbb/json/final/401582323.json`), trimmed the same way, copied 2026-12-03, 2023-24 | R1 across a turnover (2nd 3:57: foul, free throw, turnover, the shooter's layup): a turnover does not stop the search |
| `final/wbb_final_401595026.json.gz` | wehoop-wbb-raw @ cca99fa2380 (`wbb/json/final/401595026.json`), trimmed the same way, copied 2026-12-03, 2023-24 | a team rebound stops R1 (1st 3:42: missed free throw, team defensive rebound, foul, turnover, the shooter's layup) |
| `final/nba_final_401869400.json.gz` | hoopR-nba-raw @ f207f637fed (`nba/json/final/401869400.json`), trimmed to `header`, `plays` and `pickcenter`, copied 2026-12-03, 2025-26 | R1 never crosses a tick: the lone free throw at 1st 2:12 (gpn 100, after an opposing foul) is the shooter's, but his next basket is the putback at 2:00 (gpn 105); R2 moves that putback's rebound (gpn 106) |
| `final/nba_final_401869382.json.gz` | hoopR-nba-raw @ f207f637fed (`nba/json/final/401869382.json`), trimmed the same way, copied 2026-12-03, 2025-26 | R1 behind a technical (2nd 0:22.1: technical foul, timeout, challenge, technical free throw, shooting foul, free throw, the shooter's jumper): the technical free throw does not split the trip |
| `final/mbb_final_401573391.json.gz` | hoopR-mbb-raw @ 39c36d3e5ee (`mbb/json/final/401573391.json`), trimmed the same way, copied 2026-12-03, 2023-24 | R2 never crosses a tick: a player's offensive rebound (2nd 0:04, gpn 282) after his own basket at 0:09 (gpn 278) |
| `final/mbb_final_401573587.json.gz` | hoopR-mbb-raw @ 39c36d3e5ee (`mbb/json/final/401573587.json`), trimmed the same way, copied 2026-12-03, 2023-24 | a two-shot trip is not an and-one: two free throws then the same shooter's layup at one tick (1st, gpn 91-96) |
| `final/mbb_final_401581334.json.gz` | hoopR-mbb-raw @ 39c36d3e5ee (`mbb/json/final/401581334.json`), trimmed the same way, copied 2026-12-03, 2023-24 | a 1-and-1 front end is not an and-one: a free throw then the same shooter's jumper at 1st 5:20 (gpn 108-109) with no foul by the other team at the tick; R1 must not move it |
| `release_mbb_2024_401574445.parquet` | hoopR-mbb-data @ 10b52ad3 (`mbb/pbp/parquet/play_by_play_2024.parquet`), the 284 rows of game 401574445, copied 2026-12-03 | the released frame (score rebuilt in array order) that `repair_espn_pbp_order` re-scores after moving the and-one basket of 2nd half 8:38 |
| `wnba_401781604.json.gz` | `espn_wnba_pbp(401781604, raw=True)` captured 2026-11-12, 2025-07-19 WNBA All-Star Game, TEAM CLARK vs TEAM COLLIER | an exhibition: the season's excitement ranks leave it out (BB-G29) |
| `wnba_401736255.json.gz`, `wnba_401736256.json.gz` | `espn_wnba_pbp(<id>, raw=True)` captured 2026-11-12, 2025-07-16 IND @ NY and LV @ DAL | the regular 2025 games the All-Star game is ranked against |
| `pro_exhibitions_schedule.parquet` | `load_nba_schedule(2002..2026)` / `load_wnba_schedule(2006..2025)` on 2026-11-12: `league`, `game_id`, `season`, `neutral_site`, `type_abbreviation`, `notes_headline`, `home_display_name`, `away_display_name`; every All-Star / Rising Stars row (NBA 33, WNBA 16) plus the finals, Cup finals, play-ins, the Mexico City game and the three captures above | ESPN types the NBA 2013-17 and 2019 All-Star games and the 2018-20 Rising Stars `STD`; their headline still names them |

- `mbb_401920423_live.json.gz` is the ESPN summary for Northeastern at Virginia, captured on November 6, 2026 during the second half. Both teams have statistics, and neither competitor has a `winner` field. [ESPN summary](https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/summary?event=401920423)
