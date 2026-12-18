- **NFL:** passing-box `xComp` / `xCompPct` / `CPOE` are null when a feed scores only completions, as ESPN's does.
  Before, only passers with no incompletion had a value (33 rows in 2025), and sack-only passers had 0.
  Published `espn_nfl_adv_passing` rows change when that release is next rebuilt. (#1677)
