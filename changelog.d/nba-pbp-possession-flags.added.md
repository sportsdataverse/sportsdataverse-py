- **NBA / WNBA pbp:** `nba_pbp_possession_flags` gives each play-by-play row its possession's offense and defense
  team ids, `is_transition` and `is_garbage_time` from the `{nba,wnba}_stats_possessions` release (joined on the
  possession's order range), which the NCAA pbp already carries per row. (#1542)
