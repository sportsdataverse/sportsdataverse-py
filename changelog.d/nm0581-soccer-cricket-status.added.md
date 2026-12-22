- **Soccer and cricket:** the `header` frame of `espn_soccer_summary` and `espn_cricket_summary` gains `status_state`
  (`post` once the match is over), and soccer's `status_completed`. `is_final` never meant that: it marks the final of a
  competition. (#1822)
