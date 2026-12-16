- **MLB:** `mlb_baserunning_value` takes the sprint-speed leaderboard as returned (its `player_id`, integer or
  text) instead of raising ColumnNotFoundError on `runner_id`; a float id raises; tied runners sort by `runner_id`,
  so the order is stable. (#1676)
