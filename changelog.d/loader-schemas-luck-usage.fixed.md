- **Loader docs, CFB:** the returns tables of `load_cfb_team_summaries` and `load_cfb_team_summaries_weekly` list the
  15 published fumble-recovery and opponent field-goal luck columns. (#1745)
- **Loader docs, CFB percentiles:** the `_pct`, `_pos_pct` and `_conf_pct` texts give the real ceiling: the best of n
  scores 100 * n / (n + 1), not 100. (#1745)
- **Loader docs, NFL:** `load_nfl_adv_player_usage`, `load_nfl_adv_position_group_usage` and `load_nfl_adv_team_usage`
  list their red-zone share, team touch and air-yard columns (air yards are null on every row). (#1745)
- **MBB in-game WP holdout check:** scores the lineless prior again. The 2026 play-by-play release gained betting
  lines, which had replaced that prior in 4,759 of 6,275 games. The shipped model is unchanged. (#1745)
- **NHL tutorial:** the skater leaders call filters to one regular season, which the NHL stats API now requires. (#1745)
