- **NHL:** `nhl_goalie_games` leaves a goal without an `xg` out of `goals_saved_above_expected`. Such a goal counted as
  a full goal below expected. `goals` still counts it, and `nhl_goalie_gsax` already left it out. (#2113)
