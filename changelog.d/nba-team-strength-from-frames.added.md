- **NBA / WNBA team strength:** `nba_team_strength_from_frames()` builds the `nba_team_strength` table from
  possessions and schedule frames you already hold. It raises when they disagree: a `game_id` not the league's 10
  digits, a game missing or unscored in the schedule, a repeated possession, or shots that miss the points. (#1676)
