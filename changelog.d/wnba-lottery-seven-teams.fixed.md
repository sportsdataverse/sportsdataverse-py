- **WNBA:** the 2026 season's lottery odds are no longer null: `WNBA_LOTTERY_CHANCES` holds the 2027 seven-slot
  table (329 / 329 / 161 / 93 / 52 / 24 / 12 of 1,000, the first two tied and split), and `lottery_chances()` warns,
  naming league, season and size, when a lottery size has no table instead of returning None silently. (#1509)
