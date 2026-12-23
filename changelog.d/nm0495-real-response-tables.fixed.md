- **Yahoo:** the returns tables of 78 Yahoo functions list the columns the live API sends. (#1877)
- **Squiggle:** `squiggle_games` keeps `is_final` as Squiggle's finals code (an integer, 0 for home-and-away). It was
  read as true or false, so every final came back null with a warning. (#1877)
- **SHL and Basketligaen:** games not played yet have a null score; `shl_team_upcoming_games`,
  `sportality_team_upcoming_games` and the next-game-day functions gave the text `N/A`. (#1877)
- **Savant:** `mlb_statcast_leaderboard_park_factors` returns numbers for its ids, counts and indexes; it returned
  text. (#1877)
- **Docs:** the returns tables of the ASA goals-added, MLS match and standings, and NWSL lineup functions show each
  table returned, and 12 more (soccer, NFL, NBL, SHL, Basketligaen and Savant) match the live response. (#1877)
