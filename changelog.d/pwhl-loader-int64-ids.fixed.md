- **PWHL:** `load_pwhl_schedules` (`game_id`, `home_team_id`, `away_team_id`) and `load_pwhl_rosters` (`team_id`,
  `player_id`, `jersey_number`) document Int64 ids, matching the republished 2024-2027 releases; an empty result
  carries the same dtypes, and the ids-and-joins and 0.2.0 migration guides drop them from the String list. (#1615)
