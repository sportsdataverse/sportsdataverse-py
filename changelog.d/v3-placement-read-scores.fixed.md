- **NBA/WNBA:** `v3_placement=True` (`espn_nba_pbp`, `espn_wnba_pbp`, `helper_nba_play_by_play`,
  `helper_wnba_play_by_play`) reads the v3 posted score, so #1494's score-confirmed replay, period-row and free-throw
  repairs now apply when a game is placed. (#1495)
- **NBA/WNBA:** a game that keeps ESPN's posted scores is still not placed, but its trial placement now reads the v3
  score too, so whether it is labelled `order_source` `espn_array+scores_kept` can change. (#1495)
