- **NHL, PWHL:** the ridge penalty of `nhl_skater_rapm`, `nhl_skater_war` and `nhl_unit_ratings` is now chosen from
  a grid up to 80000, not 5000. At 5-on-5 cross-validation picks 40000 in both leagues, and the ratings then predict the
  next season far better: they are closer to zero. Pass `lam=` to `nhl_skater_rapm` for the old fit. (#1929)
- **NHL:** `nhl_skater_war` subtracts a replacement level refitted at that penalty: 0.038 expected goals per 60 on
  offence and 0.018 on defence, not 0.058 and 0.072. League totals of WAR fall by about half. The special-teams
  league rate goes from 4.99 to 4.98. (#1929)
