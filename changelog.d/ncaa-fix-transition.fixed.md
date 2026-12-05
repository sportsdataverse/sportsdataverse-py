- **NCAA pbp:** `is_transition` marks every row of a possession of 10 s or less that opens with the offense's
  `Draw Foul` or the defense's `Commits Foul`; bigballR's rule never fired the first (it tests `"Draws Foul"`)
  and split the second across rows. `fix_transition=False` keeps bigballR's output. (#1522)
