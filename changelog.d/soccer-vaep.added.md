- **Soccer:** `SoccerVAEP` values every action by what it does to the chance to score and to concede (VAEP on SPADL
  actions, Atomic-VAEP on `soccer_atomic_spadl()` ones), and `soccer_player_rating()` adds the values up per 90 minutes.
  `soccer_wyscout_spadl()` and `soccer_wyscout_minutes()` read the open Wyscout data: 1,941 matches, CC BY 4.0. (#2123)
