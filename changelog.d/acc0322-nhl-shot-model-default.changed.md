- **NHL:** the RAPM, WAR, special teams, unit rating and goalie GSAx functions and `nhl_shot_value` score shots with
  `nhl_shot_quality` by default; `xg_model="v1"` keeps `nhl_xg`. Shots that come scored are still measured against the
  rates of the model that scored them. The PWHL doesn't change. (#2070)
- **NHL:** `nhl_shot_value` takes `xg_model` and `players`, and `get_constants("nhl")` in `nhl_player_impact_constants`
  gives the second model's league rates. (#2070)
