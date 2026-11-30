- **NBA / WNBA / college second chance:** `second_chance_plays`, the team / player second-chance box and season
  functions, and `team_game_splits` / `player_game_splits` drop rows without a `game_id` (null, NaN or blank) with
  one `UserWarning`, as the game story does, instead of counting them as a zero-count game. (#1424)
