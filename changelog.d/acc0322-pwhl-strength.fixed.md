- **PWHL:** the shot, game, line, special-teams, RAPM and WAR tables and `pwhl_shot_xg` now count skaters from the
  penalties, not from the league's shift chart, which misses some and has the next line on when a goal goes in. 223 of
  the league's 225 power-play goals of two seasons are now on a power play; 55 were. (#1929)
- **PWHL:** `fit_pwhl_coord_xg` is clearly better for it: on 2025-26, unseen, AUC goes from 0.717 to 0.746. (#1929)
- **PWHL:** the league expected-goals rates and the replacement level are fitted on 2024-25 and 2025-26, no longer
  rough guesses, so special-teams value and WAR change. (#1929)
- **PWHL:** `pwhl_team_game_xg_rates` picks its even-strength shots by that count, so the team rates, ratings and game
  predictions built on them move: 80% of shots are kept, not 73%, and those with an extra attacker on no longer are.
  (#1929)
