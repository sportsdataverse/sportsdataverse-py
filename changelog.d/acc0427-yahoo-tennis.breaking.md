- **Yahoo tennis:** `yahoo_tennis_tournament`, `yahoo_tennis_matches_by_date` and `yahoo_tennis_tournaments_by_date`
  return one row per match (both sides, seeds, set and tiebreak scores, winner, round, status) instead of one row per
  tournament with every match inside a JSON text column, `events`. `return_parsed=False` still gives Yahoo's payload,
  and `parse_yahoo_shangrila(raw)` still builds the old table. (#1881)
