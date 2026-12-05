- **Yahoo:** `yahoo_cfb_scoreboard` raises `AssetFetchError` when `scoreboardGame` answers no games, a 204 or an empty
  body for ids `leagueGameIdsByDate` listed; it returned an empty frame. A week with no listed ids still returns
  zero rows with the 20 columns. (#1516)
