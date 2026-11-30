- **NBA / WNBA / MBB / WBB:** `espn_<lg>_pbp` labels each play's players by role (`{role}_player_id` / `_name` for the
  shooter, assister, blocker, stealer, turnover, fouler, rebounder, sub in / out and jump-ball winner / loser /
  recoverer) and adds `shot_distance` in feet, from the text's `N-foot` or else the shot coordinates. (#1421)
