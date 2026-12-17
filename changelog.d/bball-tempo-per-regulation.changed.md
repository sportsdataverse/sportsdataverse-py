- **MBB / WBB:** `adj_tempo` is per 40 minutes: overtime is scaled out before the opponent adjustment. Teams drop 0.5
  possessions on average (men) or 0.45 (women), at most 3; the median tempo rank moves 10-12 places in 2026. Efficiency
  ratings, margins and win probabilities do not move. Released ratings change when their assets are rebuilt. (#1677)
- **MBB / WBB:** `*_player_war` no longer counts overtime twice in `poss` (minutes already include it). In 2026 `poss`
  falls about 6 a player and WAR by 0.003 on average, at most 0.12, with ranks moving at most 29 places. (#1677)
- **NBA / WNBA:** `adj_pace` and `raw_pace` are per regulation game, overtime scaled out (about 0.5 lower), so expected
  margins that read them shrink by about 1% of the rating gap. `raw_game_efficiency` gains `ot_periods`. (#1677)
