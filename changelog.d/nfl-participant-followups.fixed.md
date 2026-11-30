- **NFL:** the ESPN frame and `espn_nfl_pbp_nflverse` share nflverse's rules for `tackle_with_assist_1` (the text's
  "(A, B)" tackler, which ESPN lists only as `other`), `tackle_for_loss_1` (any run or catch for a loss) and `blocked`
  ("is BLOCKED (X)"); nflverse agreement 0.00 -> 0.95, 0.69 -> 0.99 and 2/7 -> 7/7 on 48 2025-26 games. (#1422)
- **NFL:** `fumble_vec` reads the ruling that stands, so a fumble the replay reversed is no fumble, and a muffed
  punt names its muffer in `fumble_player_*`. (#1422)
