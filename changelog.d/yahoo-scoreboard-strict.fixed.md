- **Yahoo:** `yahoo_cfb_scoreboard` raises `AssetFetchError` for a listing without `data.leagues` (a 204) or a chunk
  of 150 listed ids with no games back (only null or unrequested ids count as none), and warns per chunk when some
  are missing; it returned an empty frame. A listed week with no games still returns the 20 columns. (#1516)
