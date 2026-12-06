- **NBA:** `nba_pbp_canonical`, `nba_pbp_possession_flags` and `nba_possessions_canonical` read each side's team from
  the `location` its rows most often carry; on a tie they now take the smaller team id, as hoopR's port does. polars
  returns tied modes in no fixed order, so the pick could change between runs (no release game ties). (#1563)
