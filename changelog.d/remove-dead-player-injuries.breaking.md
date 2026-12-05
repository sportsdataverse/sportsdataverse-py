- **ESPN:** removed `espn_<league>_player_injuries` for mls, ligamx, ucl, uel, nwsl, wc, wwc, college_baseball,
  college_softball and cfl: Core v2 answers HTTP 500 for every athlete (first nine) or lists no CFL
  athletes, so the wrapper could never return rows. Every other league keeps it. (#1508)
