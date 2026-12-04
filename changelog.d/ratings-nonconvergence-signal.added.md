- **Ratings:** `nba_team_ratings`, `mbb_team_ratings`, `college_hockey_ratings` and `adjust_efficiency` warn
  `RatingsConvergenceWarning` when a season's solve stops at its cap with a team's `adj_net` still moving (ratings
  unchanged); expect it on NBA and WNBA seasons with an All-Star game and on sparse early college slates. (#1489)
