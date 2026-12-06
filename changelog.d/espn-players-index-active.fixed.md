- **ESPN:** `espn_<league>_players_index()` sends no `active` filter by default in the 30 league prefixes (29 ESPN
  leagues) whose Core v2 answers HTTP 400 "'active' query param not supported": soccer, the CFL, UFL, XFL, the WNBA,
  the G League, the NBL, FIBA, Olympic and summer-league basketball, and college baseball and softball. (#1526)
