- **NFL fourth downs:** the punt landing table is fit on 2010-2025 punts, not 1999-2025. It lands 1.9 yards from the
  real 2026 punts on average, where the old one was 3.1 off, so punting looks slightly better in
  `get_4th_down_probs` and a few recommendations move to "punt". (#1837)
- **NFL punters:** `nfl_punter_value` expects about one more net yard per punt from the new table, so every punter's
  net over expected drops by about a yard. Their order barely moves. (#1837)
