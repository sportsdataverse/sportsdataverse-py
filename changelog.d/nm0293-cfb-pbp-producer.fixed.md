- **CFB:** a play whose text carries both a run and a pass is never both: unreviewed, ESPN's pass type names the
  play; reviewed, the ruling does; otherwise the run. A completion ESPN typed "Penalty" that stood, or a touchdown
  retyped "Passing Touchdown", is a pass, with its attempt and target. (#1618)
- **CFB:** ESPN's blank period-0 rows are dropped, and a period-0 play with text takes its neighbor's period; a
  period clock past 15:00 reads 15:00. (#1618)
- **CFB:** a snap ESPN filed at the no-down sentinel (-1) or with a negative distance reads the previous play's
  end state at that spot, else 1st & 10; a down outside 1-4 or a spot outside 1-99 left on a run or pass is null,
  with its distance. (#1618)
- **CFB:** the passer is read behind 2005's lead clauses ("TEAM drive start at ...", "1st and 10, ", "clock
  04:00, ", "End of 1st half, ", "Fake punt, ") and 2021's doubled "pass incomplete pass complete"; a name holding
  "kneel" ("Mckneely-Harris") no longer makes a run a kneel-down. (#1618)
- **Validation:** `passing_down_definition` reads only scrimmage snaps, and `passer_populated_on_pass` only plays
  whose text names a passer. (#1618)
