- **NBA pbp:** `nba_pbp_canonical` adds `is_paint` (a two in the lane) and `nba_pbp_possession_flags` adds the NCAA's
  event-level `is_second_chance` / `is_from_turnover`. The pbp needs `shot_value`, `x_legacy`, `y_legacy`, `sub_type`
  and `person_id`, and the possessions `period` and `tov`, which every release frame carries. (#1548)
