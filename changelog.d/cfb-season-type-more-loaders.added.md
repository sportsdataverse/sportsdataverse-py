- **CFB:** `load_cfb_model_pbp`, `load_cfb_drives` and `load_cfb_team_box` add `load_cfb_schedule`'s `season_type`
  and `season_type_id` (#1397)
- **CFB:** every game-level loader adds `is_postseason`: a postseason season type, or a game whose schedule notes name
  an FCS, D-II or D-III bracket round, which ESPN can label "regular" (blank notes in 2016-2018 read False) (#1397)
