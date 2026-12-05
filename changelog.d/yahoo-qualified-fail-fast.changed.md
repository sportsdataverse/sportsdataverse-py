- **Yahoo:** `yahoo_cfb_player_season_stats` raises `ValueError` before any request unless `qualified` is exactly
  `False`: Yahoo answers `qualified=true` with HTTP 400 whatever `sortStat`/`sortStatId` is sent. (#1516)
