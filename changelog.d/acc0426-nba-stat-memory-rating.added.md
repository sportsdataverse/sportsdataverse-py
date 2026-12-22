- **NBA:** `NBA_STAT_MEMORY_PARAMS` holds the settings of the daily rating built on per-stat memory.
  `tools/gate_stat_memory.py` tests it against `nba_current_impact`: 0.53 basis points less squared error on
  2014-2026, better in 12 of 13 seasons. Off by default, and no published rating changes. (#1802)
