- **G League periods without a clock:** the fourth quarter of 31 cup games of 2022-23 keeps its plays, possessions and
  lineups in order, with `seconds_remaining` null, not 0. `players_on_court_from_rotation()` gives an empty frame for
  a game with such a period: a rotation places players by time (#2292)
