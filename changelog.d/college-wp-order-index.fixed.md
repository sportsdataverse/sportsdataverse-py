- **MBB / WBB / WNBA:** the season win-probability compile (`build_mbb_season_wp`, `build_wbb_season_wp`,
  `build_wnba_season_wp`) sorts and scores a game in `order_index` order when every row carries a distinct one,
  so the R1 / R2 repairs (`order_repairs=True`) and the WNBA v3 placement are no longer undone. (#1493)
- **MBB / WBB / WNBA:** a game with a missing or duplicated `order_index` keeps `game_play_number` order, and a
  frame without `order_index` comes out byte-identical; released pbp carries none yet. (#1493)
