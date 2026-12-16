- **MLB:** `mlb_baserunning_value` takes the sprint-speed leaderboard as returned (its `player_id`, integer or
  text) instead of raising ColumnNotFoundError on `runner_id`; a float id raises; tied runners sort by `runner_id`,
  so the order is stable. (#1676)
- **MLB:** `mlb_baserunning_value` warns when no runner has a speed on the sprint-speed board (an empty board,
  the wrong season, or MiLB, which has none) and still scores every runner against a flat 0.5. (#1676)
