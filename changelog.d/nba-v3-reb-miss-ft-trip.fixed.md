- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` sorts a player rebound that v3 `actionId` lists just before
  the missed shot it rebounds (typed after it, with a make as the last shot before it) to just after the miss,
  flagged `reb_after_its_miss` in `order_repair` (NBA 4 games, until republished). (#1498)
- **NBA/WNBA/G League:** one shooter's free-throw trip that `actionId` lists out of attempt order, typed in it, sorts
  by attempt number with the rows it spans when at most one attempt posts a score, flagged `ft_in_trip_order`
  (NBA 28 games, 25 of them 2018 preseason). Technical free throws never move. (#1498)
