- **NBA/WNBA canonical columns:** `nba_pbp_canonical` and `nba_possessions_canonical` rechunk their input, so a
  season concat of one chunk per game no longer panics under polars 2.0. (#1621)
