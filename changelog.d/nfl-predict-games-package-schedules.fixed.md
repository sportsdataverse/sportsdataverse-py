- **NFL:** `nfl_predict_games` takes the package schedules as they come: `load_nfl_schedule` (`home_team` /
  `away_team` / `location`) and `espn_nfl_schedule` (its abbreviations), where it raised. Relocated teams map to
  the ratings' names, so `nfl_player_props` keeps the `OAK`, `SD` and `STL` players and their opponents. (#1676)
- **NFL:** `nfl_player_props`, `nfl_player_projection` and `nfl_usage_projection` load the seasons they are asked
  for. They loaded the current season only and returned no rows for any past season. (#1676)
