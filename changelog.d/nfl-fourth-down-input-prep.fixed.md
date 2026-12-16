- **NFL:** `get_2pt_wp`, `get_2pt_probs`, `get_go_wp`, `get_fg_wp` and `get_punt_wp` prepare nflverse play-by-play
  that carries `posteam_spread`, where they raised KeyError. (#1676)
- **NFL:** `fit_nfl_field_position_ep` fits processed ESPN plays, where it raised DuplicateError. Plays without ESPN's
  drive columns (nflverse's) raise ValueError, where they gave an empty curve. (#1676)
