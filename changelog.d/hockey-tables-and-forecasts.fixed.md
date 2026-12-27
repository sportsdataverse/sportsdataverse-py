- **NHL, PWHL:** PWHL team ratings leave out games nobody has played yet (they counted as 0 to 0), `nhl_player_props`
  reads each game against its own season's ratings, `nhl_player_projection` names the club of the last game played, and
  the other team's shot ends a flurry in `nhl_shot_value` also when it has no xG. (#2153)
- **NHL:** `nhl_player_projection` no longer gives NaN when a position group had none of a stat in a season it reads.
  (#2153)
- **NHL:** `after_shift_*` in `nhl_skater_games` no longer counts the next period's first shots for a shift that ended
  with its period when no faceoff was logged at that second. (#2153)
