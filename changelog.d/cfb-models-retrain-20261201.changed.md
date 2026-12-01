- **CFB:** EP, WP (spread and naive), FG, xPass, two-point and both CP boosters are retrained on finals
  reprocessed with the current processor (2004-2026; air-yards CP 2025-2026); the WP overtime correction
  is refit. (#1448)
- **CFB:** WP models now read the published `pos_team_receives_2H_kickoff` as given; they were retrained on the
  corrected flag, so the processor no longer substitutes `1 - is_home` for it. (#1448)
