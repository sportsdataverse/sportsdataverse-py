- **NFL fourth downs:** the punt landing table is fit on 2010-2025 punts, not 1999-2025. On the 2026 punts its average
  landing spot is 1.9 yards off, where the old table's was 3.1, so punting looks slightly better in
  `get_4th_down_probs`: 89 of 7,727 recommendations in 2025-2026 move to "punt". (#1837)
- **NFL punters:** `nfl_punter_value` expects about one more net yard per punt from the new table, so every punter's
  net over expected drops by about a yard. Their order barely moves. (#1837)
