- **NBA/WNBA/MBB/WBB:** `espn_<lg>_pbp(..., order_repairs=True)` moves an and-one basket ahead of its own free throw
  (R1) and a putback rebound ahead of its basket (R2) inside one clock tick, in games whose score is rebuilt, adding
  `order_index`, `order_repair` and `order_source`. Off by default. (#1482)
- **NBA/WNBA/MBB/WBB:** `repair_espn_pbp_order` applies R1 / R2 to a frame and re-sums a rebuilt score in the new
  order. (#1482)
