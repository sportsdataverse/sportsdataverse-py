- **NHL and MLB models:** `tools/fit_nhl_goals_per_win.py` and `tools/models/mlb_pitching/fit_era_siera.py` refit
  goals per win, `siera_coef` and the `x_era` baselines and compare them with the shipped values, which stay as they
  were. `siera_like` is documented as running 0.86 runs low. (#2127)
