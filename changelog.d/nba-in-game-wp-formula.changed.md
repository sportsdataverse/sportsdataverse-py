- **NBA:** `nba_in_game_win_prob` and `score_win_prob(league="nba")` use a new five-term formula and need no XGBoost.
  The old model ignored the score for very big favorites and underdogs. Live chances and excitement change. (#2222)
