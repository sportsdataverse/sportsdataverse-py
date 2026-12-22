- **`load_mlb_park_dimensions()` returns `venue_id` as `Int64`, not text.** It now joins `load_mlb_schedule()`
  on `season` and `venue_id` as it is. The published `mlb_parks` file changed on 2026-12-22, so every version of
  the package reads whole numbers now; cast a text key with `.cast(pl.Int64)` before joining. (#1812)
