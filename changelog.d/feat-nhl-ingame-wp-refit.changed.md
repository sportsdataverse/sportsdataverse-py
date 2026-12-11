- **NHL in-game WP:** `nhl_in_game_win_prob` scores a refit trained on 2011-2024: the score difference over the
  square root of the regulation time left, a fading pregame prior and an overtime term, and 1 / 0 once a lead stands
  with no regulation clock. 2025-26 holdout Brier 0.1761 -> 0.1734; pulled-goalie ECE 0.060 -> 0.015. (#1621)
