- **CFB:** `load_cfb_model_pbp`, `load_cfb_drives` and `load_cfb_team_box` add `load_cfb_schedule`'s `season_type`
  and `season_type_id` (#1397)
- **CFB:** every game-level loader adds `is_postseason`, True for a postseason season type or an FCS, D-II or D-III
  bracket game; ESPN labels the FCS rounds before the semifinals "regular", so `season_type` misses them (#1397)
