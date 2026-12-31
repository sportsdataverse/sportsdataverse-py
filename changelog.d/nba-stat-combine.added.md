- **NBA:** `fit_stat_combiner()` and `combined_stat_line()` blend each box stat's decay average, Kalman estimate, last
  ten games, age, height and schedule into one estimate for the daily rating: a ridge regression, then boosted trees
  on its misses. Off by default, and no published rating changes. (#2369)
