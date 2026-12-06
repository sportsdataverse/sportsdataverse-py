- **NFL:** `qb_epa` re-spots only a catch fumbled away (`fumble_lost`); overtime is its own half for `fixed_drive`;
  the penalty counterfactual reads the run's full gain, not the credit to the spot of the foul. (#1556)
- **CFB:** a run ESPN types "Penalty" and a catch enforced short of its end are credited to the spot of the foul, the
  rush metrics sum to the credited yards, and a penalty named for out of bounds is no kick out of bounds. (#1556)
- **CFB / NFL:** a kick a penalty wiped out has no `field_goal_result`, and a block ESPN types "Field Goal Good" is not
  made. (#1556)
