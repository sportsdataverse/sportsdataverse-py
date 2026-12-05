- **Yahoo:** `yahoo_cfb_scoreboard` raises `AssetFetchError` when `scoreboardGame` returns none of a chunk's listed
  games, and warns when it returns only some; it returned an empty frame. Rows keep each listed id once. A week
  with no listed ids still returns zero rows with the 20 columns. (#1516)
