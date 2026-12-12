- **NFL models:** parallel workers downloading one on-demand model into a shared cache no longer share a temp
  file, which left one loading a 0-byte booster and nulled `go_wp` / `fg_wp` for the first game each worker
  scored (2025 Week 1 DAL@PHI and KC@LAC). (#1642)
