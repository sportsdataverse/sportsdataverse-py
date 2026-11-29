- **CFB:** `cfb_resume` adds `win_quality` / `loss_quality` (the 12th-best team's chance of losing each win and of
  winning each loss, summed; they split `wins_above_bubble`) and `expected_wins` / `luck` (own-rating win odds). (#1380)
- **CFB:** `cfb_resume` adds `capped_margin_net` / `capped_margin_net_fbs`, least squares on margins capped at 28
  points with FCS opponents pooled or dropped; an extra view, game predictions stay on `adj_net`. (#1380)
- **CFB:** `dominance_ratings(plays)`: spread-neutral win probability over a team's plays, schedule-adjusted the way
  `adj_net` is (split-half reliability 0.75 over 2014-2023). (#1380)
- **CFB:** `rating_intervals(plays)`: `adj_net` with an 80% interval from resampling the team's own games, a sampling
  range rather than a forecast range. (#1380)
