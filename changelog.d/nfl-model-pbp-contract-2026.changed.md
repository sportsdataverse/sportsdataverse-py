- **NFL:** `load_nfl_model_pbp` documents the 2026 asset's 463 columns, every one described; `series` and
  `series_success` are Int64 in every season, cast at load until 1999-2025 are republished (#1618)
- **NFL:** with filesystem caching on, a `load_nfl_model_pbp` frame cached before this release keeps
  Int32 `series` and `series_success` until it expires (24 hours by default): call
  `sportsdataverse.nfl.clear_cache()` after upgrading (#1618)
