- **NBA / WNBA:** read-only raw-store mode with no store root now raises `RawStoreMissError` on every fetch instead
  of fetching live, and a read-only `compile_nba_season` with no captured leaguegamelog raises instead of a live
  discovery call. (#1406)
- **MBB / WBB:** a custom `fetcher=` passed to the NCAA play-by-play drivers must accept
  `fetch_game_pbp(id, force=True)`, which the retry of an empty scrape now passes so it skips the page cache. (#1406)
