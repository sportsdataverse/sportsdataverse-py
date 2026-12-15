- **NBA / WNBA / MBB / WBB:** `*_predict_games`, `strength_of_schedule`, the season sims and `*_bracket_sim` take the
  package schedules as shipped (ESPN `home_id` / `away_id`, Int32): team ids are aligned to the ratings' dtype at the
  boundary instead of failing the join. (#1676)
