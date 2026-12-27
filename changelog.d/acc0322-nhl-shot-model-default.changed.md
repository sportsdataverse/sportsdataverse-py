- **NHL:** the RAPM, WAR, special teams, unit rating and goalie GSAx functions and `nhl_shot_value` score shots with
  `nhl_shot_quality` by default. `xg_model="v1"` keeps `nhl_xg`; a `model_dir` with only its files needs it too. The
  PWHL doesn't change. (#2070)
- **NHL:** with `xg_scored=True` those functions read the model from the plays: `nhl_shot_quality` when they have
  `x_on_goal`, else `nhl_xg`, as in the published plays. `xg_model=` overrides that. (#2070)
- **NHL:** `nhl_xg` drops the outcome chances and `x_on_goal` that `nhl_shot_quality` left on the plays, because they
  don't belong to the `xg` it writes. (#2070)
- **NHL:** `nhl_shot_value` takes `xg_model` and `players`, and `get_constants("nhl")` in `nhl_player_impact_constants`
  gives the second model's league rates. (#2070)
