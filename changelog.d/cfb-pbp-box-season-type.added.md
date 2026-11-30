- **CFB:** `load_cfb_pbp` / `load_cfb_player_box` add `load_cfb_schedule`'s `season_type` and `season_type_id` (pbp
  falls back to `seasonType`); `CFBPlayProcess` reads them from the summary header. Filter on `season_type` before
  `week <= N`: postseason weeks restart at 1, and early FCS playoff rounds are labelled "regular". (#1391)
