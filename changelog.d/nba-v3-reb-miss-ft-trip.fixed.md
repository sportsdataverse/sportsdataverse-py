- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` sorts a player rebound that v3 `actionId` lists just before
  the missed shot it rebounds (typed after it, with a make as the last shot before it) to just after the miss,
  flagged `reb_after_its_miss` in `order_repair` (NBA 4 games, until republished). (#1498)
- **NBA/WNBA/G League:** `reb_after_its_miss` counts a free throw as a make only when its description carries a
  "(N PTS)" tally; a free throw whose result the feed leaves unreadable moves nothing. (#1498)
- **NBA/WNBA/G League:** one shooter's free-throw trip that `actionId` lists out of attempt order, typed in it, sorts
  by attempt number with the rows it spans when at most one attempt posts a score, flagged `ft_in_trip_order`
  (NBA 28 games, 25 of them 2018 preseason). (#1498)
- **NBA/WNBA/G League:** `ft_in_trip_order` never moves technical free throws, free throws with no known shooter or
  tick, a shooter whose attempts split into more than one trip in a tick, or two trips whose runs share a
  row. (#1498)
- **NBA/WNBA:** `place_espn_by_v3` reads the v3 `team_id` when the release carries it and casts `team_id` and
  `person_id` to Int64, so the v3 order it ranks ESPN rows by includes `reb_after_its_miss`. No WNBA game
  changes. (#1498)
- **NBA:** as a side effect of the v3 rebound repair, one ESPN game changes order: 400828881 (2016), where 2 rows
  swap and Derrick Favors' missed jumper at 2nd 10:37 now precedes his own offensive rebound. (#1498)
