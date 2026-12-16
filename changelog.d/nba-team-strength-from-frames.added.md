- **NBA / WNBA team strength:** `nba_team_strength_from_frames()` builds the `nba_team_strength` table from
  possessions and schedule frames you already hold. It raises when they disagree: `game_id` dtype, a missing season,
  made shots that do not add up to the points, or no game of the season type. (#1676)
