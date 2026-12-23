- **`espn_golf_leaderboard()` and `espn_golf_scoreboard()` return `event_id` and `player_id` as `Int64`, not text**,
  like the other ESPN functions, so they join without a cast. Compare with `401811941`, not `"401811941"`, and cast
  stored text ids with `.cast(pl.Int64)`. (#1859)
