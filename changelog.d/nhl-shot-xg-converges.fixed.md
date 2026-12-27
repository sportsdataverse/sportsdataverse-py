- **NHL:** `fit_shot_xg` runs its solver to the optimum, so `nhl_expected_assists` gives the same numbers on every
  processor. It used to stop early, and a single shot's value could differ from one machine to the next. (#2163)
