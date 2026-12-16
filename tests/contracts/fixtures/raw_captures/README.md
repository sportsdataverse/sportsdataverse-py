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

To regenerate, copy the same paths from the commits above.
