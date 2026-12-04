- **NBA/WNBA:** `espn_<lg>_pbp(..., v3_placement=True)` (and `helper_<lg>_play_by_play`) orders a rebuilt-score
  game inside each clock tick by the stats.nba.com / stats.wnba.com v3 event order (2013 on, at least 95% of rows
  aligned; else the R1 / R2 repairs). Off by default. (#1491)
- **NBA/WNBA:** v3 placement adds `order_index`, `order_repair` and `order_source` (plus `v3_game_id` and
  `v3_action_number`) after `score_source`. A game that keeps ESPN's posted scores stays in array order. (#1491)
- **NBA/WNBA:** a missing v3 release or crosswalk row warns `V3PlacementWarning` and falls back to R1 / R2; a
  failed v3 or crosswalk fetch raises `AssetFetchError`. (#1491)
- **NBA/WNBA:** `place_espn_by_v3` applies that placement to any ESPN frame given v3 rows and the schedule
  crosswalk, and re-sums a rebuilt score in the new order. (#1491)
- **errors:** `V3PlacementWarning`, a `UserWarning` subclass a producer can turn into an error. (#1491)
