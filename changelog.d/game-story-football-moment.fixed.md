- **Game story:** the football moment (`cfb_game_story` / `nfl_game_story`) no longer lands on the opening
  kickoff's step from the pregame line, a timeout row, or a play whose `home_wp_after` disagrees with the next
  play's `home_wp_before` by more than 0.05 (a misread after-state). Field goals and kick returns stay in. (#1457)
