- **NHL, PWHL:** PWHL team ratings leave out games nobody has played yet (they counted as 0 to 0), `nhl_player_props`
  reads each game against its own season's ratings, `nhl_player_projection` names the club of the last game played, and
  the other team's shot ends a flurry in `nhl_shot_value` also when it has no xG. (#2153)
- **NHL:** `nhl_player_projection` gives 0 instead of NaN, and the `after_shift_*` columns of
  `nhl_skater_games` use the right period. (#2153)
