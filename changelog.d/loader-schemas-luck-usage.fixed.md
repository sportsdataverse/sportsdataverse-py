- **Loader docs, CFB:** the returns tables of `load_cfb_team_summaries` and `load_cfb_team_summaries_weekly` list the
  15 published fumble-recovery and opponent field-goal luck columns. (#1744)
- **Loader docs, NFL:** `load_nfl_adv_player_usage`, `load_nfl_adv_position_group_usage` and `load_nfl_adv_team_usage`
  list their red-zone share, team touch and air-yard columns (air yards are null on every row). (#1744)
- **MBB in-game WP holdout check:** scores the lineless prior again. The 2026 play-by-play release gained betting
  lines, which had replaced that prior in 4,759 of 6,275 games. The shipped model is unchanged. (#1744)
- **NHL tutorial:** the skater leaders call passes the season the NHL stats API now requires. (#1744)
