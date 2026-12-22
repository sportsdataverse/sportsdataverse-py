- **NBA:** `player_stat_games()` and `stat_line()` track each box stat with its own memory instead of one
  365-day window; `box_prior_features(line=)` and `current_impact_prior(line=)` accept the result. Off by
  default, and no published rating changes. (#1794)
