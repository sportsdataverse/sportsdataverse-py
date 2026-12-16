- **NBA / WNBA / MBB / WBB:** `*_predict_games`, and the MBB / WBB `strength_of_schedule` and `*_season_sim`, accept
  ESPN's Int32 `home_id` / `away_id` from the package schedules: they are aligned to the ratings' dtype, so the join no
  longer fails. The season sims still need games against unrated opponents dropped first. (#1676)
- **MBB / WBB:** `*_bracket_sim` aligns the field's `team_id` to the ratings' dtype the same way. (#1676)
