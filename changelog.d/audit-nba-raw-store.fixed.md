- **NBA:** the raw store no longer caches a quarter box with an empty (throttled) period, which later runs read
  as a hit. Delete any `boxscoretraditionalv3_period` file whose periods are all `{}`: it still reads as a hit. (#1406)
- **NBA:** `compile_nba_season(league_id="20")` (or `"10"`) with the NBA store set no longer compiles NBA games
  under the other league. Per-game caches are keyed by `lineup_source` too, so each game recompiles once. (#1406)
- **NBA / WNBA:** `*_RAW_JSON_READONLY=0` or `false` no longer turns read-only on (only `1`, `true` and `yes`
  do), and an unpadded game id is stored in its own season folder, not `2001/`. (#1406)
- **MBB / WBB:** the stats.ncaa.org play-by-play retry of an empty scrape re-fetches instead of re-reading the cached
  page, and a page is written to the cache atomically, so a killed run cannot leave a truncated page. (#1406)
