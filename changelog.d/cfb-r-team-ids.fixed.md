- **College football:** `home_team_id` and `away_team_id` in `load_cfb_pbp_r()` are `Int64` in every season. The
  release files rebuilt on December 29, 2026 store them as text, so `== 333` stopped working. (#2231)
