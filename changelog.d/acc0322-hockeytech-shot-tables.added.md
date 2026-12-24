- **AHL, OHL, QMJHL, ECHL:** `ahl_shot_value` (and `ohl_`, `qmjhl_`, `echl_`) gives every shot on goal its expected
  goals, from a new bundled model of those leagues, with strength, danger, rebounds, flurries and location. (#1927)
- **AHL, OHL, QMJHL, ECHL:** `ahl_team_games`, `ahl_goalie_games` and `ahl_shooter_games` give one row per game and
  team, goalie or shooter. Team and goalie rows are split by strength, with time; goalies get goals saved above
  expected. (#1927)
- **AHL, OHL, QMJHL, ECHL:** `ahl_arena_adjusted_shots` takes out each arena's habit of recording shots too near the
  net or too far from it, which is 1 to 2 feet on average in these leagues. (#1927)
