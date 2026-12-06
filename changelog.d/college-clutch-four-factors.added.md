- **MBB/WBB:** `mbb_team_season_rates` / `wbb_team_season_rates` take `pbp_counts=True` to rate the four factors from
  each possession's own box (`ncaa_possessions_canonical`), as the NBA does, so `clutch` has them too; the `all`
  split matches the team box (eFG% and TOV% correlation 1.0, 2026). `ncaa_possession_rate_rows` takes `pbp=`. (#1577)
