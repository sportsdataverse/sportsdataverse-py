- **NFL:** overtime `wp` / `vegas_wp` (`enrich_nfl_pbp`, `calculate_win_probability`) and `air_wpa` / `yac_wpa`
  use a port of nflfastR's rule-aware overtime model (#644); `enrich_nfl_pbp` matches live nflverse to 1e-6 (2025
  overtime `wp` MAE was 0.1065). Published values change at the next NFL model pbp rebuild. (#1671)
