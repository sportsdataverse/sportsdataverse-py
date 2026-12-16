- **NFL:** `get_2pt_wp`, `get_go_wp` and `get_punt_wp` prepare their input on nflverse play-by-play (they raised
  KeyError), and `fit_nfl_field_position_ep` fits processed ESPN plays instead of raising DuplicateError. (#0)
