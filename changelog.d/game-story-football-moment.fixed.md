- **Game story:** the football moment (`cfb_game_story` / `nfl_game_story`) skips timeout rows, plays before the
  first snap that don't score (the pregame step), and, where both WP columns exist, non-scoring plays whose
  `home_wp_after` sits over 0.05 (0.15 across a timeout) from the next play's `home_wp_before` in the period. (#1457)
