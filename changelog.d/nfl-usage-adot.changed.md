- **NFL usage tables report average target depth when the misses are charted**: `create_usage_box(league="nfl")` fills
  `air_yards`, `air_yards_targets` and `adot` for a game whose incompletions carry air yards, as nfl-data's builds take
  them from the NFL's own charting. On ESPN's own plays, which have air yards on completions alone, they stay null.
  A game built before `nfl_model_pbp` holds the charting is null too, and its players' season rows with it, until the next
  build.
