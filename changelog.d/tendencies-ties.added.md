- **Football tendencies:** `tendencies()` reads an optional Boolean `ctx_tie` / `def_ctx_tie` column and counts
  `ties_{context}` / `def_ties_{context}` beside the wins, so a record's losses are games minus wins minus ties. Without
  the column the output is unchanged, and `win_rate_{context}` stays wins over games.
