- **CFB:** a play whose text carries both a run and a pass is never both: unreviewed, it is the play the text names
  first; reviewed, the ruling decides. A completion ESPN typed "Penalty" that stood, or a touchdown retyped
  "Passing Touchdown", is a pass, with its attempt and target. (#1618)
- **CFB:** ESPN's blank period-0 rows are dropped, and a period-0 play with text takes its neighbor's period; a
  period clock past 15:00 reads 15:00. (#1618)
- **CFB:** a snap at ESPN's no-down sentinel (-1) or a negative distance takes the previous play's end state at
  its spot; failing that, 1st & 10, but a later down keeps a null distance (and null `standard_down` /
  `passing_down`), its "1st down" text still converting the series. (#1618)
- **CFB:** the passer is read behind 2005's lead clauses ("TEAM drive start at ...", "1st and 10, ", "clock
  04:00, ", "End of 1st half, ", "Fake punt, ") and 2021's doubled "pass incomplete pass complete"; a name holding
  "kneel" ("Mckneely-Harris", "Kneeland") no longer makes a run a kneel-down. (#1618)
- **Validation:** `passing_down_definition` reads only scrimmage snaps, and `passer_populated_on_pass` only plays
  whose text names a passer. (#1618)
