- **Second-chance stats:** `second_chance_plays`, `team_second_chance_box` and `player_second_chance_box` count
  the offense's plays after its first offensive rebound of a possession (FGA, FGM, 3s, FTs, points, assists) for
  NBA, WNBA, MBB and WBB; the season summaries are `team_/player_second_chance_season`. (#1412)
- **Game splits:** `team_game_splits` and `player_game_splits` carry the `sc_*` columns, and the game story's
  `second_chance_points` reads `team_second_chance_box`'s `sc_pts`. (#1412)
