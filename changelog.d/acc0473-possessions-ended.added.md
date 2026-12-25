- **NBA / WNBA:** `nba_player_possessions_ended()` and `wnba_player_possessions_ended()` give the share of defensive
  possessions a player ends with a steal, a block the defense recovers or a charge drawn, with season ranks. Charges
  start in 2015-16 for the NBA; the WNBA doesn't publish them, so `charges_drawn` is null there. (#1958)
