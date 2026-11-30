- **NHL:** `load_nhl_pbp`, `load_nhl_pbp_full` and `load_nhl_pbp_lite` document shootout rows (`period_type` `SHOOTOUT`,
  `"1v0"`, null `xg`, scoring attempts as `GOAL` while the score stays level) and describe `event_type`, `period_type`
  and the running `home_score` / `away_score`; take a shootout game's final from `load_nhl_schedule`. (#1440)
