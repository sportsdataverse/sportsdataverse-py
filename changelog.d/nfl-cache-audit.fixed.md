- **NFL:** the `load_nfl_*` cache hands pandas callers the loaders' own Arrow-backed dtypes, so a nullable Int64 id is
  `int64[pyarrow]` on a cache hit in every cache mode, not `float64` (`"123.0"` after `astype(str)`). (#1401)
- **NFL:** `enrich_nfl_pbp` keeps every loaded model in its per-process cache; a 4-slot cache evicted each of the ~10
  boosters one enrich loads before its reuse, so every call reloaded them all. (#1401)
- **NFL:** `build_nfl_season` caches a game only when every play is `status_type_completed`, so a game built at halftime
  or with no plays is rebuilt on the next call instead of being served for the cache TTL. (#1401)
