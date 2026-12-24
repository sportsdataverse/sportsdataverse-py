- **NHL, PWHL:** `nhl_unit_ratings` and `pwhl_unit_ratings` rate lines and pairs at 5-on-5 only, from 5-on-5 player
  ratings. That predicts a line's later results better. `strength_states=None` counts every situation as before.
  (#0000)
- **NHL, PWHL:** the RAPM, WAR, line, special-teams and goals-saved functions raise `ValueError` for an unknown
  `league`, also on empty input. The PWHL ones raise it for a string `xg_model`: they take a fitted model. (#0000)
