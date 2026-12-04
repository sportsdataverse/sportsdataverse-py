- **NBA/WNBA:** `espn_<lg>_pbp(..., v3_placement=True)` orders a rebuilt-score game inside each clock tick by the
  aligned stats.nba.com v3 event order (2013 on, at least 95% of rows aligned; else R1 / R2, warning when the v3
  release or crosswalk row is missing), adding `v3_game_id` and `v3_action_number`. Off by default. (#1491)
- **NBA/WNBA:** `place_espn_by_v3` applies that placement to any ESPN frame given v3 rows and the schedule
  crosswalk, and re-sums a rebuilt score in the new order. (#1491)
