- **CFB:** `load_cfb_pbp`, `load_cfb_player_box` and `CFBPlayProcess` plays carry `load_cfb_schedule`'s
  `season_type` and `season_type_id` (the loaders read that season's schedule). ESPN restarts weeks at 1 for the
  postseason, so filter `season_type == "regular"` before a `week <= N` cut. (#1391)
