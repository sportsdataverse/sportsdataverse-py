- **NBA:** `nba_pbp_canonical`, `nba_pbp_possession_flags` and `nba_possessions_canonical` take the smaller team id when
  two teams tie for a `location`, as hoopR's port does: polars returns tied modes in no fixed order, so the pick could
  change between runs (no release game ties). (#1563)
- **MBB:** `mbb_shot_quality`'s zone model takes the smaller `point_value` when a cell splits evenly between 2s and 3s,
  for the same reason. (#1563)
