- **NBA and WNBA:** `load_nba_stats_team_strength()` and `load_wnba_stats_team_strength()` load adjusted team
  ratings, schedule strength, pace and the four factors for every season since 1996-97 (WNBA: 1997). (#PRNUM)
- **College basketball:** `college_shot_events()` and `college_shot_attempts()` feed men's and women's shots to
  `rolling_windows()` and `metric_curves()`. (#PRNUM)
- **Basketball:** `basketball_team_games()` and `basketball_percentiles()` build the 1st to 99th percentile of 24
  team-game rates for an NBA, WNBA or college season. (#PRNUM)
