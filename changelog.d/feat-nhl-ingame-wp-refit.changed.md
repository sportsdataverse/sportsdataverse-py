- **NHL in-game WP:** `nhl_in_game_win_prob` scores a refit on 2010-11 to 2023-24: the score difference over the square
  root of the regulation time left, a fading pregame prior, an overtime term, and 1 / 0 once a lead stands with no
  regulation clock. On the 2024-25 and 2025-26 holdout Brier 0.1767 -> 0.1740, pulled-goalie ECE 0.052 -> 0.011. (#1622)
- **NHL in-game WP:** a tied end of regulation scores as the overtime it goes to (no jump at the overtime faceoff), and
  a shootout attempt's 1-v-0 skaters and empty net no longer read as a power play or a pulled goalie. (#1622)
- **NHL in-game WP:** the refit's level slips (constant prior): it under-predicts home wins by 0.005 overall (the
  2026-11-13 model over-predicted by 0.0012) and 0.010 on pulled-goalie plays (was 0.0075 under). (#1622)
