- **MLB:** the new `mlb_retrosheet` release holds Retrosheet's plays, box scores, game logs and reference tables as
  parquet, 1871 to 2026; `load_mlb_retrosheet_plays()` and the box score loaders read a season from it when it is
  there, and from retrosheet.org otherwise. (#1907)
