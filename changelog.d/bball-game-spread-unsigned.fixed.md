- **NBA/WNBA/MBB/WBB pbp:** `game_spread` is stored unsigned: older captures baked ESPN's signed spread into it. The
  side stays in `home_team_spread` (positive = home favored), and a nonzero one sets `home_favorite`. (#1623)
