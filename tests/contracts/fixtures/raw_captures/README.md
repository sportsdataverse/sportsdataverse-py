<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [raw_captures fixtures (scraping-domain checks)](#raw_captures-fixtures-scraping-domain-checks)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# raw_captures fixtures (scraping-domain checks)

Real captures, copied byte-for-byte from local checkouts of the `-raw` repos on
2026-12-15 (the repo's end-of-file hook then appended a final newline to the
three Shield `.json` files; their JSON is unchanged).
`tests/contracts/test_raw_capture.py` commits them into a throwaway
git repo per test (the checks list captures with `git ls-tree`); its negative
cases mutate copies of these files, never the files here.

| file(s) | source repo | commit | source path |
|---|---|---|---|
| `nfl/espn/raw/2026/401873119..401873125.json.gz` (7 files) | `sportsdataverse/nfl-raw` | `addce727e55ab00c70d96c6ff16147cc3b3832de` | same path (`nfl/espn/raw/2026/`) |
| `nfl/raw/2026/2026_15_{SF_LAC,SEA_PHI,CHI_BUF}.json` | `sportsdataverse/nfl-raw` | `addce727e55ab00c70d96c6ff16147cc3b3832de` | same path (`nfl/raw/2026/`) |
| `nfl/espn/crosswalk/games.json` | `sportsdataverse/nfl-raw` | `addce727e55ab00c70d96c6ff16147cc3b3832de` | `nfl/espn/crosswalk/games.json`, the 8 rows with `espn_event_id` 401873119..401873126, re-indented |
| `single/nba_raw_401910031.json.gz` | `sportsdataverse/hoopR-nba-raw` | `453c4e0a3e3a` | `nba/json/raw/401910031.json`, gzipped (`gzip -9`) |
| `single/cfb_final_401858286.json.gz` | `sportsdataverse/cfbfastR-cfb-raw` | `f52206ed6f58` | `cfb/json/final/401858286.json`, gzipped |
| `single/nhl_final_2025021177.json.gz` | `sportsdataverse/fastRhockey-nhl-raw` | `76b864424d60` | `nhl/json/final/2025021177.json`, gzipped |
| `single/nhl_raw_2026020532.json.gz` | `sportsdataverse/fastRhockey-nhl-raw` | `1620dc7c0670` | `nhl/json/raw/2026020532.json`, gzipped |
| `nhl_schedule_master_tail.parquet` | `sportsdataverse/fastRhockey-nhl-raw` | `76b864424d6087257226476aeaa1e4cbbf5848ba` | `nhl/nhl_schedule_master.parquet`, its last 6 rows rewritten with pyarrow keeping the file's original key-value metadata |
| `single/pwhl_final_18.json.gz` | `sportsdataverse/fastRhockey-pwhl-raw` | `c42213723618` | `pwhl/json/final/18.json`, gzipped |
| `single/pwhl_raw_142.json.gz` | `sportsdataverse/fastRhockey-pwhl-raw` | `c42213723618` | `pwhl/json/raw/142.json`, gzipped |
| `pwhl_schedule_master.parquet` | `sportsdataverse/fastRhockey-pwhl-raw` | `c42213723618` | `pwhl/pwhl_schedule_master.parquet`, whole file (500 games, seasons 2024 to 2027) |
| `single/mlb_statsapi_824445.json.gz` | `sportsdataverse/baseballr-mlb-raw` | `7a2215e3d8d6` | `mlb/raw/statsapi/2026/824445.json.gz` |
| `single/mlb_statsapi_849817_unfinished.json.gz` | `sportsdataverse/baseballr-mlb-raw` | `7a2215e3d8d6` | `mlb/raw/statsapi/2026/849817.json.gz` |
| `mlb_manifest/{2025,2026}.csv` | `sportsdataverse/baseballr-mlb-raw` | `7a2215e3d8d6` | `mlb/raw/manifest/{2025,2026}.csv`, the header and 3 / 8 whole rows, with LF line endings |
| `single/nba_stats_playbyplayv3_0022600433.json.gz`, `single/nba_stats_boxscoretraditionalv3_period_0022600437.json.gz`, `single/nba_stats_hustlestatsboxscore_0022600397.json.gz` | `sportsdataverse/hoopR-nba-stats-raw` | `c9542ad1746a` | `nba_stats/json/{endpoint}/2027/{game_id}.json`, gzipped |
| `nba_stats_schedule/{2026,2027}.json` | `sportsdataverse/hoopR-nba-stats-raw` | `c9542ad1746a` | `nba_stats/json/scheduleleaguev2/{2026,2027}.json`, one game of each type plus an unplayed one, `weeks` emptied |
| `single/wnba_stats_boxscoretraditionalv3_1022600239.json.gz`, `single/wnba_stats_boxscoresummaryv2_1022600050.json.gz` | `sportsdataverse/wehoop-wnba-stats-raw` | `bb786c4e50dc` | `wnba_stats/json/{endpoint}/2026/{game_id}.json`, gzipped |
| `single/ncaa_mbb_raw_6634733.json.gz`, `single/ncaa_mbb_json_6645197.json.gz` | `sportsdataverse/ncaa-mbb-hoops-raw` | `b58fb8b01576` | `mbb/raw/2027/6634733.json.gz`, `mbb/json/6645197.json.gz` |
| `ncaa/mbb_xwalk_2026.json`, `ncaa/mbb_xwalk_2027.json.gz` | `sportsdataverse/ncaa-mbb-hoops-raw` | `b58fb8b01576` | `mbb/xwalk/espn_game_id/{2026,2027}.json`: 6 rows of 2026, all 2,762 of 2027 (gzipped) |
| `single/ncaa_wbb_raw_6642207.json.gz`, `single/ncaa_wbb_json_6639716.json.gz` | `sportsdataverse/ncaa-wbb-hoops-raw` | `3c68cd52e9d4` | `wbb/raw/2027/6642207.json.gz`, `wbb/json/6639716.json.gz` |
| `single/ncaa_mfb_raw_6599413.json.gz`, `single/ncaa_mfb_json_6620497.json.gz` | `sportsdataverse/ncaa-mfb-football-raw` | `2b6a5d41f280` | `mfb/raw/2027/6599413.json.gz`, `mfb/json/6620497.json.gz` |
| `ncaa/mfb_schedule_2027.parquet` | `sportsdataverse/ncaa-mfb-football-raw` | `2b6a5d41f280` | `mfb/schedules/parquet/2027.parquet`, the 84 rows dated December 5, 2026 or later |
| `ncaa/mbb_schedule_master.parquet` | `sportsdataverse/hoopR-mbb-raw` | `cc3f328a4959` | `mbb/mbb_schedule_master.parquet`: season 2027 and the 6 games of 2026 above, 4 columns |
| `ncaa/cfb_schedule_master.parquet` | `sportsdataverse/cfbfastR-cfb-raw` | `abcfe3fd542a` | `cfb/cfb_schedule_master.parquet`: season 2026 from December 5 on, 4 columns |

The PWHL and MLB rows were copied on 2026-12-22, the NBA and WNBA stats rows on 2026-12-26,
the NCAA rows on 2026-12-27.

What they cover:

- The 7 ESPN captures are the five 2026 week-14 finals dated 2026-12-13..15
  (401873119..401873123) and two week-15 pregame captures (401873124/5). The
  crosswalk rows add 401873126, a scheduled game with no capture, which must not
  count as missing.
- The three Shield files are pregame shells whose inner `id` is the crosswalk's
  `shield_game_id`, not the filename's nflverse id: the `inner_id_column` path.
- The first three `single/` captures (the smallest completed-game capture of the
  scanned seasons in each repo) cover the other id-path shapes (`header.id`,
  `gameId`, `game_info[0].game_id`) and are checked against the committed
  production baselines with the production `MIN_REQUIRED_FILES` gate.
- `nhl_raw_2026020532` is a 2026-27 shootout game written by the Python scraper, which
  stores the API payload as served: numeric `teamGameStats` values, no `details` on
  period markers, `pptReplayUrl` only where the API sends it. It must pass the baseline;
  `tests/test_nhl_api_web_parsers.py` also runs sdv-py's four game-center parsers on it.
- The NHL tail keeps the R attributes blob that polars refuses as non-UTF-8
  metadata, so the schedule loader's pyarrow fallback is exercised on the real
  bytes.
- The PWHL schedule stores dates without a year (`"Wed, Nov 26"`) beside an END-year
  season. Captures 18 and 142 carry full ISO dates, so they check the year the loader works out.
- The MLB manifest rows include spring training, exhibition and All-Star games (never
  captured, so never owed) and a cancelled regular-season game.
- `mlb_statsapi_849817_unfinished` is a real defect: the manifest calls the 2026-10-18
  playoff game final, but its capture was saved while the game was still scheduled.
- The NCAA singles are among the smallest captures of 2026-27 with every page or section present; the
  very smallest lack one (no shot chart, no individual stats page), which the drift check reads as scattered variance.
- The men's crosswalk has no dates or results, so `ncaa/mbb_schedule_master.parquet` supplies them. Its 6 rows
  of 2026 are the three `known_missing` games and three captured ones.

To regenerate, copy the same paths from the commits above.
