- **NBA/WNBA/MBB/WBB:** `repair_espn_pbp_order` no longer depends on the order the rows arrive in: a shuffled or
  sorted frame gets the rows, scores and `end_*_seconds_remaining` / `lag_` / `lead_` columns the array-order frame
  gets (a rebuilt score is summed from the tick's lowest score less that row's points). (#1491)
