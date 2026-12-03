- **MBB / WBB:** the college in-game win probability now knows who has the ball: the boosters read the new
  `in_game_features` column `home_possession` in place of `home_has_ball`, which they never used. Better than the
  boosters it replaces on every 2026 and 2024 cell (log loss -0.0005 to -0.0007); NBA / WNBA unchanged. (#1459)
