- **MLB:** `load_mlb_pitches` has a new last column, `is_placeholder`, in all 39 seasons from December 24, 2026. It
  marks pitches that look made up in MLB's own feed: 142,311 pitches in 1,353 games, all 1988-1999. Leave them out of
  pitch counts. No other value changed. (#1887, #1933)
