- **CFB play-by-play:** `yds_penalty` and `penalty_yards_signed` are signed by the fouling side in the offense's
  frame (positive when `penalized_team` is the defense, negative for the offense); the yards do not change. The team
  box's `penalty_yards` sums their magnitude: it subtracted a printed "(-N Yards)" before. (#1676)
