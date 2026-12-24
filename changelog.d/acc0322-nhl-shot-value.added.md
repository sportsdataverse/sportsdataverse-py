- **NHL:** `nhl_shot_value` gives every shot attempt its flurry-adjusted, score and venue adjusted and created
  expected goals, its danger band and what happened next; `nhl_shot_value_summary` sums them per shooter, team or
  goalie. `nhl_shooting_talent` and `nhl_deserve_to_win` read the same frame. (#1911)
- **PWHL:** `pwhl_shot_value` and `pwhl_shooting_talent` do the same for PWHL play-by-play. (#1911)
- **NHL:** `nhl_arena_adjusted_shots` takes out each arena's habit of recording shots too near the net or too far
  from it. It matters most before 2023-24. `pwhl_arena_adjusted_shots` does it for the PWHL. (#1911)
