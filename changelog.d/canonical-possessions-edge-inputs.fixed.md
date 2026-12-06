- **NBA:** `nba_possessions_canonical` and `nba_pbp_possession_flags` take a possession without an order range (two
  raised "cover the same order_index"): it covers no row, and without a start it gets no `duration_seconds` and is
  no other possession's previous one, as in hoopR (#296). (#1566)
- **NBA:** `nba_pbp_possession_flags` no longer groups possessions with a null period as one period, so none of them
  is "from turnover" off another's turnover, as in hoopR. (#1566)
- **MBB:** `ncaa_pbp_shot_locations` treats a NaN chart time as missing and takes a Float64 `shot_value`.
  `ncaa_pbp_canonical` and `ncaa_possessions_canonical` read an empty-string ESPN team id as null and read a padded,
  `"12.0"` or Float64 id as R's `as.integer` does. (#1566)
