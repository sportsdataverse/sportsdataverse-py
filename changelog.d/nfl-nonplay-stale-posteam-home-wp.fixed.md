- **NFL non-play `home_wp` / `wpa`:** oriented by the row `wp` is filled from (nflfastR #606), not a stale `posteam`:
  fixes inverted `home_wp` on `END QUARTER 2` and on `END QUARTER 4` before overtime, and the play before's `wpa`
  (158 released 2025 rows: 100 `home_wp`, 58 `wpa`; 2026: 114, 71 and 43). `*_wp_post` use the same team. (#1450)
