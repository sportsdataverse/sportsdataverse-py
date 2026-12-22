- **UEFA:** `uefa_matches`, `uefa_teams` and `uefa_players` work without `limit` and `offset`, which UEFA answers with a
  404: they default to the first 500 rows, and warn when there may be more. (#1822)
