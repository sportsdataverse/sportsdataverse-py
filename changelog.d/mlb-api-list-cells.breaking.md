- **MLB:** a list left inside one cell of a Stats API table (`runners`, `play_events` in `mlb_play_by_play()`, ...) is
  now JSON text; it was Python's `str()` of the list. Read it with `json.loads`, not `ast.literal_eval`. (#1951)
