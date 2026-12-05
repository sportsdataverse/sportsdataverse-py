- **ESPN:** an empty page from a Core v2 list wrapper (`teams_core`, `player_injuries`, `venues`, ...)
  is a zero-row frame with the documented columns, not a frame with none; `parse_items` takes the
  `documented_table=` the generated wrappers pass. (#1504)
