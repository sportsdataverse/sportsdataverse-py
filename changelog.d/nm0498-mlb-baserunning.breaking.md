- **MLB:** `advancement_opportunities` returns six kinds of play instead of three (adds first to home and tag-ups from
  first and second) and new columns (`outcome`, `outs`, the play's keys). It and `mlb_baserunning_value` need the
  inning, outs and score columns of the Statcast frame, and raise ValueError naming any that are missing. (#0000)
- **MLB:** `mlb_baserunning_value` compares a runner with the average runner on plays of the same kind and depth, and
  charges outs on the bases (`outs_on_bases`). Pass the sprint-speed board, now optional, for runners as fast as he
  is. Every value changes. (#0000)
- **MLB:** `mlb_stolen_base_value`'s `sb_run_value` is now what the runner's attempts came to, steals and outs. It
  used to ignore the outcomes. The new `sb_runs_above_expected` compares that with the modeled odds. (#0000)
