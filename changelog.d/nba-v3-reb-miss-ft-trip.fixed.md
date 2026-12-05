- **NBA/WNBA:** `enhanced_pbp_from_payload` sorts a player rebound that v3 `actionId` lists just before the missed
  shot it rebounds (typed after it, with a make as the last shot before it) to just after the miss, flagged
  `reb_after_its_miss` in `order_repair` (NBA 4 games, until republished). (#1498)
- **NBA/WNBA:** `reb_after_its_miss` counts a free throw as a make only when its description carries a "(N PTS)"
  tally; a free throw whose result the feed leaves unreadable moves nothing. (#1498)
- **NBA/WNBA:** one shooter's free-throw trip that `actionId` lists out of attempt order, typed in it, sorts by
  attempt number with the rows it spans when at most one attempt posts a score and the live ball backs it, flagged
  `ft_in_trip_order`: 27 rows in 3 NBA games (0049600063, 0049700045, 0011700007), none in the WNBA. (#1498)
- **NBA/WNBA:** the live ball backs attempt order when every attempt's result is known, what follows the last attempt
  (a rebound after a miss, none after a make) fits attempt order and not the listed order, and no made attempt is
  followed in its tick by a ball row other than a free throw. A frame that ends before that row is unread. (#1498)
- **NBA/WNBA:** the trip is judged again in the final order, after the other repairs; a trip that no longer fits
  stays as listed. In the release this keeps all 9 moved trips. (#1498)
- **NBA/WNBA:** without the live-ball condition the repair moved 45 trips (141 rows, 28 NBA games); the last attempt
  supported 9 (the 9 it now moves), ruled out 1 (0011700042, 1st 1:22) and fit both orders in 35. (#1498)
- **NBA/WNBA:** the made-attempt condition decides no release trip; edits of real trips test it. (#1498)
- **NBA/WNBA:** `ft_in_trip_order` never moves technical free throws, free throws with no known shooter or tick, a
  shooter whose attempts split into more than one trip in a tick, or two trips whose runs share a row. (#1498)
- **G League:** both repairs also run on G League v3 payloads; their effect there is not measured. (#1498)
- **NBA/WNBA:** `place_espn_by_v3` reads the v3 `team_id` when the release carries it and casts `team_id` and
  `person_id` to Int64, so the v3 order it ranks ESPN rows by includes `reb_after_its_miss`. No WNBA game
  changes. (#1498)
- **NBA:** as a side effect of the v3 rebound repair, one ESPN game changes order: 400828881 (2016), where 2 rows
  swap and Derrick Favors' missed jumper at 2nd 10:37 now precedes his own offensive rebound. (#1498)
- **NBA:** `ft_in_trip_order` changes no ESPN game: none of the 3 v3 games it moves has an ESPN match. (#1498)
