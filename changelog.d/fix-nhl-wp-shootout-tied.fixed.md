- **NHL in-game WP:** every shootout row scores as tied overtime. The 2011-2020 pbp adds the winner's shootout goal to
  the score, sometimes before the shootout is decided, and `nhl_in_game_win_prob` read it as a lead and settled the
  game at 1 / 0 (2,439 rows); the model file is unchanged. (#1627)
