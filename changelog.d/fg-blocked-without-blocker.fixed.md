- **CFB / NFL:** `field_goal_result` is `blocked` when the play text says the kick was blocked, not only its type
  (2004-13 CFB types a block "Field Goal Missed"); the special-teams box counts a blocked field goal with no named
  blocker and credits the block to the team that did not kick. Rebuild the `usage_st_*` seasons to pick it up. (#1536)
