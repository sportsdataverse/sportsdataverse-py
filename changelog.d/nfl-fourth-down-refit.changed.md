- **NFL fourth down:** `fd_model.ubj` and `wp_model.ubj` now come from the `nfl_model_artifacts` release (nfl-data's
  gated refits), cached under `<cache_dir>/models/nfl_model_artifacts/`, so a copy of the frozen `nfl_4th_down_models`
  pair is never read. `go_boost`, `go_wp`, `fg_wp` and `punt_wp` move on every fourth down. (#1469)
