- **MLB:** `mlb_win_expectancy()` starts every game at 0.5 (two equal teams, no home advantage), scores a tie 0.5, and
  takes `prior_weight` and an optional `scheduled_innings` in `results` (7-inning doubleheaders); in
  `mlb_win_probability_added()` a game's last row is null and its first now holds the first plate appearance. (#1796)
