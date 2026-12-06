<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NBA Engine Fixture Provenance](#nba-engine-fixture-provenance)
  - [Game ids captured](#game-ids-captured)
  - [Files per game directory](#files-per-game-directory)
  - [`cdn_playbyplay.json` / `cdn_boxscore.json` — v3->v2 adapter structured-truth oracle](#cdn_playbyplayjson--cdn_boxscorejson--v3-v2-adapter-structured-truth-oracle)
    - [Capture metadata](#capture-metadata)
    - [Why these fixtures exist](#why-these-fixtures-exist)
    - [Measured counts (pinned as regression floors)](#measured-counts-pinned-as-regression-floors)
  - [`boxv3_periods.json` — quarter-box grounding capture (Task 1)](#boxv3_periodsjson--quarter-box-grounding-capture-task-1)
    - [Capture metadata](#capture-metadata-1)
    - [Pinned params + verified oracle](#pinned-params--verified-oracle)
  - [Regeneration](#regeneration)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NBA Engine Fixture Provenance

This directory holds committed, offline oracle fixtures for the sdv-py NBA
v3-native possession/lineup engine (Phase 0 onward) and the hoopR v3->v2
play-by-play adapter (`sportsdataverse/nba/nba_v3_v2_adapter.py`). One
subdirectory per captured game, keyed on the `stats.nba.com` `GameID`.

## Game ids captured

| Game ID | Season | Matchup (away @ home) | Notes |
|---|---|---|---|
| `0022100001` | 2021-22 Regular Season | Brooklyn Nets (1610612751) @ Milwaukee Bucks (1610612749) | 2021-10-19, season opener |
| `0022200001` | 2022-23 Regular Season | Philadelphia 76ers (1610612755) @ Boston Celtics (1610612738) | 2022-10-18, season opener; see `0022200001/README.md` for the Phase 0 fixture methodology (`lineups_expected.parquet` / `enhanced_pbp_expected.parquet` derivation + pbpstats cross-check) |
| `0022300001` | 2023-24 Regular Season | Cleveland Cavaliers (1610612739) @ Indiana Pacers (1610612754) | 2023-11-03; the original `desc_extract2.py` scratchpad-proven fixture (assist 55/55, block 14/14, steal 17/17) |
| `0022500584` | 2025-26 Regular Season | `playbyplayv3.json` only, copied unmodified from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2026/`, captured 2026-07-22) | The event-order example (intake ACC-2026-0126): `actionNumber` puts Curry's and-one FT (88) ahead of his layup (89) at 1st 5:42, and the 4th 9:28 replay row (566) after a FT, so the score dips 94 -> 93; `actionId` orders both |
| `0011700007` | 2017-18 Preseason, Sydney Kings @ Utah Jazz | `playbyplayv3.json.gz` only, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2018/0011700007.json`, store commit 8d9b9120cc; the payload's own `meta.time` 2025-02-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 469 actions are unmodified | The `ft_in_trip_order` example: at 2nd 9:47 `actionId` lists Exum's missed 2 of 2 (146) before his made 1 of 2 (147, the only posted score, 40-23), while `actionNumber` types them 186-187 in attempt order; the repair sorts the pair as typed. At 1st 5:32 Rubio's 2 of 2 (70) is listed before his missed 1 of 2 (71) and the dead-ball team rebound typed between them (72, typed 76), and the three stay as listed: the missed last attempt is followed by its rebound, so the live ball says nothing against the listed order |
| `0011700042` | 2017-18 Preseason, New Orleans Pelicans @ Chicago Bulls | `playbyplayv3.json.gz` only, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2018/0011700042.json`, store commit 8d9b9120cc; the payload's own `meta.time` 2025-02-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 539 actions are unmodified | The trip `ft_in_trip_order` must leave: at 1st 1:22 `actionId` lists Clark's made 2 of 2 (111, typed 146) before his missed 1 of 2 (112, typed 145) and the Pelicans team rebound (113, typed 167). As listed, the missed last attempt is followed by that rebound, which fits the live ball; attempt order would put the rebound right after the made free throw, which does not, so the trip stays as listed |
| `0011700010` | 2017-18 Preseason, San Antonio Spurs @ Sacramento Kings | `playbyplayv3.json.gz` only, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2018/0011700010.json`, store commit 8d9b9120cc; the payload's own `meta.time` 2025-02-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 469 actions are unmodified | The `ft_in_typed_order` example: at 3rd 0:01.1 `actionId` lists Murray's 3 of 3, 2 of 3 and 1 of 3 (358-360) and the rebound of the missed first (361) in reverse, while `actionNumber` types them 487-490 in attempt order; the repair sorts the four as typed |
| `0012200067` | 2022-23 Preseason, Atlanta Hawks @ New Orleans Pelicans | `playbyplayv3.json.gz` only, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2023/0012200067.json`, store commit 8d9b9120cc; the payload's own `meta.time` 2025-02-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 483 actions are unmodified | The `period_row_at_typed_position` example: the end-of-2nd row is typed 335 and posts 63-67, the score before the technical free throw typed 339 (64-67), but `actionId` 249 lists it after that free throw (248); the repair sorts it before the free throw |
| `0021700520` | 2017-18 Regular Season, Philadelphia 76ers @ Portland Trail Blazers | `playbyplayv3.json.gz` only, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2018/0021700520.json`, store commit 8d9b9120cc; the payload's own `meta.time` 2025-02-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 492 actions are unmodified | The `replay_at_typed_position` example: at 4th 0:14 the Instant Replay is typed 642, before McCollum's free throws 643-644, and posts the pre-trip 109-105, but `actionId` 481 lists it after them (479-480); the repair sorts it before the trip |
| `0022400718` | 2024-25 Regular Season, Cleveland Cavaliers @ Detroit Pistons | `playbyplayv3.json.gz` only, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2025/0022400718.json`, store commit f178c2b385; the payload's own `meta.time` 2025-04-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 553 actions are unmodified | The second `ft_in_typed_order` example: at 4th 0:56 the technical pair typed 712-713 is listed 516-517, after the pair typed 714-715 and listed 514-515, so the posted score runs backwards until the four sort as typed |
| `0029800075` | 1998-99 Regular Season, New Jersey Nets @ Miami Heat | `playbyplayv3.json.gz` only, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/1999/0029800075.json`, store commit 3dae6c6fa6; the payload's own `meta.time` 2025-02-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 497 actions are unmodified | The `reb_after_its_miss` example: at 4th 7:40 `actionId` lists Gill's rebound (422, `actionNumber` 434) before his missed jumper (423, typed 433), so the rebound follows Brown's made layup at 8:07; the repair sorts it after the miss. At 4th 8:54 Weatherspoon's rebound (411, typed 422) before his own second miss (412, typed 423) is the near-miss that stays |
| `0029600750` | 1996-97 Regular Season, Minnesota Timberwolves @ Vancouver Grizzlies | `playbyplayv3.json.gz` only, the payload unmodified and gzipped, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/1997/0029600750.json`, store commit 19828469fd; the payload's own `meta.time` 2025-02-17) | The `own_sub_after_own_events` example: at 4th 11:25 `actionId` lists `SUB: Reeves FOR Abdur-Rahim` (321) before Abdur-Rahim's free throw 2 of 2 (322); the repair sorts the sub after it. |
| `0030500001` | 2005-06 All-Star Game, East @ West | `playbyplayv3.json.gz` only, the payload unmodified and gzipped, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2006/0030500001.json`, store commit 8d9b9120cc; the payload's own `meta.time` 2025-02-17) | At 1st 3:38 `SUB: Pierce FOR O'Neal` is typed between O'Neal's own free throws (88, between 84 and 89): `sub_before_last_ft` leaves the shooter's own sub after his last free throw. |
| `0021000075` | 2010-11 Regular Season, Miami Heat @ New Orleans Hornets | `playbyplayv3.json.gz` only, the payload unmodified and gzipped, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2011/0021000075.json`, store commit 9a1ce6882f; the payload's own `meta.time` 2025-02-17) | At 4th 8:51 `actionId` lists `SUB: Wade FOR James` (347) before James's bad-pass turnover (349); `own_sub_after_own_events` sorts the sub after it. |
| `0029900528` | 1999-00 Regular Season, Miami Heat @ Vancouver Grizzlies | `playbyplayv3.json.gz` only, the payload unmodified and gzipped, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2000/0029900528.json`, store commit d6a9abaf4d; the payload's own `meta.time` 2025-02-17) | At 2nd 5:14 `SUB: Brown FOR Mourning` (152) and `SUB: Mourning FOR Thorpe` (154) come before Mourning's own free throws (155, 156): he comes back on, so `own_sub_after_own_events` leaves his sub where it is. The re-entry tests respell him on 152 or 154. |
| `0012500008` | 2025-26 Preseason, Philadelphia 76ers @ New York Knicks | `playbyplayv3.json.gz` only, the payload unmodified and gzipped, from the `hoopR-nba-stats-raw` store (`nba_stats/json/playbyplayv3/2026/0012500008.json`, store commit bfbd2807ca; the payload's own `meta.time` 2025-10-02) | At 2nd 10:29 Hart is ejected (155), `SUB: Kolek FOR Hart` (157) follows, then Kolek's jump ball (159) and a Hart turnover (160) with Chandler's steal (161), both `actionNumber` 220. `own_sub_after_own_events` leaves the sub; the tests drop rows to check each guard and the anchor past the steal. |
| `1042000304` | WNBA 2020 Regular Season (ESPN 401244179) | `playbyplayv3.json.gz` only, from the `wehoop-wnba-stats-raw` store (`wnba_stats/json/playbyplayv3/2020/1042000304.json`, store commit 8b0b011eb; the payload's own `meta.time` 2025-02-17). Trimmed to the `game` object (the `meta` request block dropped), re-serialized compact and gzipped; the 370 actions are unmodified | The `putback_reb_before_make` example: at 2nd 3:45 `actionId` lists McCoughtry's rebound (148, `actionNumber` 204) after her own putback layup (147, `actionNumber` 205); the repair sorts the rebound back before the basket |

## Files per game directory

| File | Source | Description |
|---|---|---|
| `playbyplayv3.json` | `stats.nba.com/stats/playbyplayv3` | Raw v3 play-by-play payload; `payload["game"]["actions"]` is the action list |
| `playbyplayv3.json.gz` | `stats.nba.com` / `stats.wnba.com` `playbyplayv3` (via the raw stores) | The same payload, gzipped (`0011700007`, `0011700010`, `0011700042`, `0012200067`, `0021700520`, `0022400718`, `0029800075` and `1042000304` only) |
| `boxscoretraditionalv3.json` | `stats.nba.com/stats/boxscoretraditionalv3` | Raw v3 box score; home/away team + per-player roster under `payload["boxScoreTraditional"]` |
| `gamerotation.json` | `stats.nba.com/stats/gamerotation` | Raw rotation stints (Phase 0 on-court oracle input) |
| `lineups_expected.parquet` | pbpstats `LiveEnhancedPbp` (Phase 0 primary oracle) | On-court 10 per distinct v3 action_number |
| `enhanced_pbp_expected.parquet` | v3 payload (self-derived) | Enhanced play metadata + canonical `order_index` total order |
| `cdn_playbyplay.json` | `cdn.nba.com` live-data feed | Structured-truth oracle for the v3->v2 adapter's secondary-player extraction (see below) |
| `cdn_boxscore.json` | `cdn.nba.com` live-data feed | Companion box score for the same live-data feed (currently unused by the adapter tests, captured alongside `cdn_playbyplay.json` for completeness / future use) |
| `boxv3_periods.json` | `stats.nba.com/stats/boxscoretraditionalv3` (per-period range query) | Quarter-box grounding capture (Task 1 of the quarter-box lineups plan); `{"1": {...}, "2": {...}, ...}` keyed on period number, one verbatim `boxscoretraditionalv3` envelope per period at its pinned opening `StartRange`/`EndRange` window (see below) |

See `0022200001/README.md` for the detailed Phase 0 provenance of the first
five files (capture method, the `LiveEnhancedPbp` oracle, the `order_index`
tiebreak derivation, and the 4-part cross-check).

## `cdn_playbyplay.json` / `cdn_boxscore.json` — v3->v2 adapter structured-truth oracle

### Capture metadata

- **Capture date:** 2026-07-02
- **Source URLs:**
  - `https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{gameId}.json`
  - `https://cdn.nba.com/static/json/liveData/boxscore/boxscore_{gameId}.json`
- **Required headers:** `Referer: https://www.nba.com` and
  `Origin: https://www.nba.com` — the `cdn.nba.com` host rejects requests
  missing these. No TLS impersonation or auth token is needed (unlike
  `stats.nba.com`'s JA3 fingerprint gate).

### Why these fixtures exist

`cdn_playbyplay.json` is the NBA's own richer "live" play-by-play feed. Unlike
`playbyplayv3.json` (the `stats.nba.com` v3 feed the adapter consumes as
input), every action here carries `assistPersonId` / `blockPersonId` /
`stealPersonId` directly — no description-regex parsing required. That makes
it an independent, structured ground truth for two things the v3 feed itself
does NOT expose:

1. **`tests/nba/test_nba_v3_v2_adapter.py`'s Task 2 tests** compare the
   v3-derived `player2_id`/`player3_id` (recovered via description-regex +
   structural block/steal association, see
   `_extract_secondary_players`) against this fixture's
   `assistPersonId`/`blockPersonId`/`stealPersonId` fields at the same
   `actionNumber` — a 1-to-1 agreement check against structured truth, not a
   self-referential check against the adapter's own output.
2. **Task 4's pbpstats round-trip test** feeds `cdn_playbyplay.json` +
   `cdn_boxscore.json` through a vendored pbpstats checkout's own `live` data
   provider and compares its possessions/period-starters against the same
   game's v3-derived-then-adapted-to-v2 frame fed through pbpstats'
   `stats_nba` provider — an independent-oracle cross-check, not a
   round-trip through the adapter's own logic.

`cdn_boxscore.json` is captured alongside `cdn_playbyplay.json` because
pbpstats' file-mode `live` data provider requires both files to construct a
`Game` object (`Boxscore` + `Possessions` sources); it is not otherwise read
directly by the adapter test suite today.

### Measured counts (pinned as regression floors)

| Game ID | actions | assist | block | steal |
|---|---:|---:|---:|---:|
| `0022100001` | 603 | 44 | 18 | 11 |
| `0022200001` | 526 | 40 | 6 | 16 |
| `0022300001` | 576 | 55 | 14 | 17 |

These per-field counts match `_EXPECTED_MATCH_RATES` in
`tests/nba/test_nba_v3_v2_adapter.py` exactly (100% agreement on all three
fields, all three fixtures — no roster name-collision misses observed).

## `boxv3_periods.json` — quarter-box grounding capture (Task 1)

### Capture metadata

- **Capture date:** 2026-07-03
- **Source:** `stats.nba.com/stats/boxscoretraditionalv3`, called once per
  period via `sportsdataverse/nba/tools/capture_boxv3_periods.py`
  (`SDV_PY_NBA_STATS_LIVE=1`, curl_cffi Chrome impersonation, ~2s throttle
  between calls; residential IP required).
- **Purpose:** grounds the quarter-box lineups plan's period-opening
  on-court derivation (Task 2+) in a real, verified param shape before any
  seeder/algorithm is built against a guess.

### Pinned params + verified oracle

Hypothesis (pbpstats convention, confirmed by reading pbpstats'
`StartOfPeriod._get_period_boxscore_request_params` "rt2_start_window" mode
directly): `RangeType=2`, `StartRange=period_start_tenths`,
`EndRange=period_start_tenths + 10` (a 1-second opening window), where
`period_start_tenths = ((period-1)*720 if period<=4 else 2880+(period-5)*300) * 10`.
Pinned into `sportsdataverse/nba/nba_lineups.py` as `_QUARTER_BOX_RANGE_TYPE`
and `_period_start_range(period)`.

**Verified against all 3 fixture games:**

- **Period 1 is the hard oracle and it holds exactly**: the range-box
  candidates equal the boxscore starters 1:1 (5 per team, 0 extra/missing)
  on every fixture game. Every player shows the `"0:00"` minutes sentinel
  (the window is only 1/10s wide, so no meaningful clock time has accrued).
- **Periods 2+ can return MORE than 5 raw candidates per team** (observed up
  to 9) when a substitution happens at, or essentially at, the
  period-opening tick — the endpoint has no way to disambiguate "about to
  sub out" from "about to sub in" at an exact boundary tie. This was
  verified NOT to be a window-width artifact: zero-width (`StartRange ==
  EndRange`), the pinned 1-second window, and a widened 5-second window all
  returned identical candidate sets for the affected period/team-sides.
  pbpstats itself carries a whole substitution-order narrowing pass (plus a
  `RangeType=1` fallback) for exactly this reason — narrowing the
  period-2+ candidates down to exactly 5 is intentionally deferred to a
  downstream task, not solved here. `tests/nba/test_nba_lineups.py`
  encodes both findings: `test_period_start_range_period1_matches_boxscore_starters`
  (hard, exact-5 oracle for period 1) and `test_boxv3_periods_fixture_shape`
  (a `>=5` floor for every period, documenting the raw shape).

## Regeneration

Re-capture with the same URLs (`Referer`/`Origin: https://www.nba.com`
headers) and overwrite the files (stem-matched). The parser/adapter tests are
payload-agnostic so a newer capture keeps working as long as the schema
doesn't drift; if the measured assist/block/steal counts change, update
`_EXPECTED_MATCH_RATES` (and the table above) to match. Re-capture
`boxv3_periods.json` with `sportsdataverse/nba/tools/capture_boxv3_periods.py`
(same game IDs, `RangeType=2` window); if the period-1-matches-starters
oracle stops holding, treat it as a real regression, not a stale fixture.
