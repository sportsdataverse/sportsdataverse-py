- **WNBA / NBA:** `exp_total` uses the season's own average pace as of the ratings, not a fixed 95 (WNBA) or 99.5 (NBA).
  On later games WNBA totals were 20-25 points low and are now within 2 (2021-2026); NBA 2026 goes from 8.8 high to 2.4.
  `avg_pace` sets it by hand in `predict_total` and `expected_possessions`. (#1677)
- **WNBA / NBA:** player lines use that average, and `pace_proj` moves with it. Mean points in 2026, players projected
  for 10+ minutes who played: WNBA 7.7 to 10.3 (actual 10.7), NBA 13.3 to 12.6 (actual 12.6). (#1677)
- **MBB / WBB:** `exp_total` uses the season's own average tempo and the average game length. Error against later games
  falls slightly (men 2025: 13.05 to 12.97 points); the mean stays within 1 point once teams have 8 games. (#1677)
- **MBB / WBB:** the released ratings' `adj_tempo` still counts overtime until they are rebuilt. With this version
  they put `exp_total` about 1 point too high (men 2026); ratings computed with this version don't. (#1677)
