- **NFL:** overtime fourth downs value each branch with nflfastR's overtime model, not the regulation boosters, and
  match nflverse's next-snap WP (2019-2025); regulation rows are unchanged. An overtime row needs its possession
  number (`ot_possession`, else `game_id` + `drive`): without one it is NaN and warns. (#1671)
