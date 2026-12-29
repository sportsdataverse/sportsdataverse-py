- **College football:** `load_cfb_pbp_r()` returns `home_team_id` and `away_team_id` as `Int64` and the four timeout
  counts as `Int32` in every season. The release files store the ids as text and some seasons' timeouts as
  decimals. (#2231)
