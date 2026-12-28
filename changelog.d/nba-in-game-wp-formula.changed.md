- **NBA:** `nba_in_game_win_prob` and `score_win_prob(league="nba")` use a new model, a five-term formula. The old one
  ignored the score for very big favorites and underdogs. Live chances and excitement scores change; XGBoost is not needed. (#PRNUM)
