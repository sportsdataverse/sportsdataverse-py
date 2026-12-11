- **NHL in-game WP:** `nhl_in_game_win_prob` scores a refit: the score difference over the square root of the
  regulation time left, a fading pregame prior, an overtime term, and 1 / 0 once a lead stands with no regulation
  clock. On the 2024-25 and partial 2025-26 holdout Brier 0.1761 -> 0.1734, pulled-goalie ECE 0.060 -> 0.015. (#1622)
- **NHL in-game WP:** the refit's level slips (constant prior): it under-predicts home wins by 0.009 overall (was
  0.0001) and 0.015 on pulled-goalie plays (was 0.0075), and overall ECE goes 0.0105 -> 0.0119. (#1622)
