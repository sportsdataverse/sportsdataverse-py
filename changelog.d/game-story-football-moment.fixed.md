- **Game story:** the football moment (`cfb_game_story` / `nfl_game_story`) skips the opening kickoff's step from
  the pregame line, timeout rows, and non-scoring plays whose `home_wp_after` sits over 0.05 from the next play's
  `home_wp_before` (0.15 across a timeout): a misread after-state. Field goals and kick returns stay in. (#1457)
