- **NFL:** timeout and warning rows with a play after them carry its win probability in every column (`wp_before`,
  `wp`, `vegas_wp`, `home_wp` and their kin), so charts of a game lose those false spikes. (#2360)
- **NFL:** `touchdown` and `offense_score_play` are False on touchdowns a penalty or review took away, and on
  kickoffs nobody returned that ESPN types "Kickoff Return Touchdown". (#2360)
- **NFL:** `wp_after_naive` of a game's last play names the winner when that play changed possession. (#2360)
- **College football and NFL:** an extra point ESPN books on the next play goes to its touchdown. (#2360)
