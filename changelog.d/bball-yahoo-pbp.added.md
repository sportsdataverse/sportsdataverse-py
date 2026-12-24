- **Yahoo basketball:** `yahoo_nba_pbp()`, `yahoo_wnba_pbp()`, `yahoo_mbb_pbp()` and `yahoo_wbb_pbp()` read Yahoo's
  play-by-play into one row per play: shooter, assister, blocker, turnover and foul type, shot value and place. Yahoo
  lists many fouls and turnovers more than once; `is_repeat` marks the extra rows. Without them, team totals match the
  box score 98% of the time in the NBA and 97% in the WNBA.
