- **WNBA / NBA:** `exp_total` uses the season's own average pace as of the ratings, not a fixed 95 (WNBA) or 99.5 (NBA).
  On later games WNBA totals were 20-25 points low and are now within 2 (2021-2026); NBA 2026 goes from 8.8 high to 2.4.
  `avg_pace` sets it by hand in `predict_total` and `expected_possessions`. (#0)
- **WNBA / NBA:** player lines use that average. WNBA points projections were about 27% low and go from 7.7 to 10.3
  a player-game in 2026 (actual 10.7); NBA ones fall from 13.3 to 12.6 (actual 12.6). `pace_proj` moves with them. (#0)
- **MBB / WBB:** `exp_total` uses the season's own average tempo and the average game length. Error against later games
  falls slightly (men 2025: 13.05 to 12.97 points); the mean stays within 1 point once teams have 8 games. (#0)
