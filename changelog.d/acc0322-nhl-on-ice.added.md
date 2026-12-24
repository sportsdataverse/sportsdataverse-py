- **NHL:** `nhl_skater_games` gives every skater's game by situation: ice time, shifts, shots, expected goals and
  attempts on the ice and on the bench, and game score. `nhl_skater_totals` sums it over a season. (#1911)
- **NHL:** `nhl_line_games` gives the same counts for each forward line and defence pair, with the hits, takeaways,
  giveaways, faceoffs, blocks and penalties on both sides and the line's ice-time rank in the game. (#1911)
- **NHL:** `nhl_team_games` and `nhl_goalie_games` give one row per team, or per goalie, for each game and situation:
  time, shots and expected goals for and against, goals saved above expected, and box counts. (#1911)
- **NHL:** `nhl_shot_shift_context` says, for every shot, how long the shooter and both sides had been on the ice,
  the forwards and defenders out, and the length and time left of each side's penalty. (#1911)
- **PWHL:** `pwhl_skater_games`, `pwhl_line_games`, `pwhl_team_games`, `pwhl_goalie_games` and
  `pwhl_shot_shift_context` give the same tables from PWHL play-by-play and shifts. (#1911)
