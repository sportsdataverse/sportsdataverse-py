- **NBA/WNBA/G League:** `players_on_court_from_rotation` resolves a row at a substitution's clock in the frame's
  event order (`order_index`, else row position) instead of `action_number`, so lineups follow the rows' own order
  once v3 rows are ordered by `actionId`. No change on frames ordered by `action_number`. (#1474)
