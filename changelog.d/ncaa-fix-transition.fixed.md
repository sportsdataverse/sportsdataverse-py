- **NCAA pbp:** `is_transition` is a possession flag: a possession of 10 s or less opened by the offense's `Draw Foul`
  or the defense's `Commits Foul` is transition on every row. bigballR's rule never fired the first and split both by
  row team, so it also flagged defense rows after an offensive foul. `fix_transition=False` keeps bigballR's. (#1522)
