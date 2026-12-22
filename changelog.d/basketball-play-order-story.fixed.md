- **NBA / WNBA / MBB / WBB:** `season_game_excitement()` and `nba_game_story()` read each game in its corrected
  play order (`order_index`) where every play has one, not by ESPN's `game_play_number`, so the score no longer
  steps back mid-game (404 of 435 games of the NBA 2026-27 file); a story's `order` is the place in that order. (#1818)
