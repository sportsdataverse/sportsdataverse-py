- **ESPN play-by-play:** `espn_{nba,wnba,mbb,wbb}_pbp`, `load_{nba,wnba,mbb,wbb,cfb,cfb_model}_pbp`, the
  `CFBPlayProcess` plays and the `espn_nhl_pbp` plays carry `play_id`, an Int64 copy of the ESPN play `id`
  right after it (loaders derive it per season; a release that ships one keeps it). NFL keeps nflverse's. (#1390)
