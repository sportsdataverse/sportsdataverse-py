- **NHL:** `in_game_features` and `nhl_in_game_win_prob` need a `period` column (the overtime clock restarts each
  period) and raise `ValueError` without one; `in_game_features` adds `reg_sec_remaining` and `is_overtime`. (#1622)
