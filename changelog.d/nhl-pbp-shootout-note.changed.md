- **NHL:** `load_nhl_pbp`, `load_nhl_pbp_full` and `load_nhl_pbp_lite` document shootout rows (`period_type` `SHOOTOUT`,
  null `xg`, scoring attempts as `GOAL`, a level running score from season 2015 on) and describe `event_type`,
  `period_type`, `home_score` and `away_score`; take a shootout game's final from `load_nhl_schedule`. (#1440)
