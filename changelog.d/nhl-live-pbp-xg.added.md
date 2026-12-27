- **NHL:** `nhl_game_pbp(game_ids)` returns a game's play-by-play with expected goals while it is being played, in the
  shape of `load_nhl_pbp_full`; `include_shifts=True` adds line changes and the players on the ice.
  `nhl_web_pbp_to_full()` converts saved payloads without a request. (#PRNUM)
