- **Yahoo tennis:** the tournament and by-date functions return one row per match (sides, seeds, set scores, winner,
  round, status), not one per tournament with matches as JSON text in `events`. `return_parsed=False` still gives
  Yahoo's payload, and `parse_yahoo_shangrila(raw)` the old table. (#1881)
