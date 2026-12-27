- **hockeytech**: `pwhl_game_shifts()` and the other HockeyTech leagues' shift readers treat a shift that the league
  never closed as open again. The feed now ends such a shift at `00:00`, which kept the player on the ice until the
  end of the period in `on_ice_home` / `on_ice_away`, the strength state and time on ice. (#2097)
