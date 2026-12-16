- **NBA / WNBA team strength:** `nba_team_strength_from_frames()` builds the `nba_team_strength` table from
  possessions and schedule frames you already hold. It raises when they disagree: a `game_id` not 10-character text,
  a game not in the schedule, a repeated possession, shots that do not match the points or no game to rate. (#1676)
