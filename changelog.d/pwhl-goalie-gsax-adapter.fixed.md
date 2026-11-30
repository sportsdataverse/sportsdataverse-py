- **PWHL:** `pwhl_goalie_gsax` now runs on `load_pwhl_pbp` / `load_pwhl_shifts` frames (it raised
  `ColumnNotFoundError`), crediting each on-net shot to the goalie the feed names on it; `nhl_goalie_gsax`
  returns `shots` as Int64. (#1435)
