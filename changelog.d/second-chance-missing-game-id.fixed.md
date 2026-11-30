- **Basketball second chance:** the `*_second_chance_*` functions, `team_game_splits` / `player_game_splits` and
  `game_page_tables` drop rows without a `game_id` (null, NaN or blank) with one `UserWarning`, as the game story
  does, instead of counting them as a zero-count game or raising. (#1424)
