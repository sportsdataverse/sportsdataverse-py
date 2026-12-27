- **NHL:** `nhl_skater_war` divides by 6.081 goals per win instead of 6.596, so every `war` is 8.5% larger: the old
  value counted the Rangers and the Islanders as one club. The published `load_nhl_skater_war` tables still use
  6.596, and PWHL values don't change. (#9999)
- **MLB:** `siera_like` uses coefficients fitted on next-season ERA instead of seeds that ran 0.86 runs low. On
  2024-2026 it misses that ERA by 1.07 runs (RMSE), where the seeds missed by 1.39. (#9999)
