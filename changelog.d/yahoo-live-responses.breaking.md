- **Yahoo:** `yahoo_playbook_league_odds(league="ncaaf")` returns one row per game, as the other leagues do. It gave one
  row with every game in one JSON cell. The conference list Yahoo sends beside the games is no longer in the table;
  `return_parsed=False` has it. (#2103)
