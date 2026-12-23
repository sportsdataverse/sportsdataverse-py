- **Yahoo:** `yahoo_playbook_golf_tournament` returns a dict of two frames, `stat_types` and `events`. It returned one
  frame of stat types, without the tournament; read that frame from `["stat_types"]`. (#1879)
- **Savant:** `mlb_statcast_leaderboard_park_factors` returns its ids, counts and indexes as numbers, not text. Drop any
  cast from text, and compare ids with integers. (#1879)
