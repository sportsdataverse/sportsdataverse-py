- **NCAA pbp:** `is_transition` flags every row of a possession opened, within 10 s of the previous event, by the
  offense's `Draw Foul` or the defense's `Commits Foul`. bigballR tested `"Draws Foul"` and each row's team, so it
  missed offense rows after a defensive foul. `fix_transition=False` keeps bigballR's flag. (#1522)
