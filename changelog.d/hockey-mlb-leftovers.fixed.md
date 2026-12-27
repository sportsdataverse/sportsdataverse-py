- **MLB, NHL:** `sportsdataverse.mlb.mlb_pbp` and `sportsdataverse.nhl.nhl_teams` are the functions again; each name
  gave the module of the same name, so calling it failed. (#1951)
- **PWHL:** `pwhl_player_props()` takes the caller's own `load_skater_boxscores` and `team_ratings`; passing either
  raised a `TypeError`. (#1951)
- **NHL:** `build_stints()` warns with the teams it cannot match to an abbreviation; their shifts were dropped without
  a word. The `nhl_xg` and `nhl_player_props` docs now say how penalty shots and seasons work. (#1951)
