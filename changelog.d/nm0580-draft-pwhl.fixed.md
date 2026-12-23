- **WNBA and NBA draft picks carry team, position and college names again.** ESPN moved them to lists beside the picks.
  A payload for another draft year now raises `ValueError` instead of being stored under the season asked for. (#1847)
- **`pwhl_shot_xg()` fills `empty_net` and `penalty_shot` on shots that scored.** The feed records them on the goal row
  after the shot, so both were always empty. (#1847)
