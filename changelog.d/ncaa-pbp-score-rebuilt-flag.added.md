- **MBB/WBB:** `parse_ncaa_bb_game_pbp(..., order_repairs=True)` adds `home_score_rebuilt` / `away_score_rebuilt`
  (made shots' points summed in play order, so they never dip) and `score_rebuilt_flag` (true where they differ from
  the posted score); null on pages that parse no shot, and the posted scores stay. (#1676)
