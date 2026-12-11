- **NHL in-game WP:** every shootout row scores as tied overtime. The 2010-2020 pbp adds the winner's shootout goal to
  the score, sometimes before the shootout is decided, and `nhl_in_game_win_prob` read it as a lead and settled the
  game at 1 / 0 (3,011 rows). The model file is unchanged. (#1627)
- **NHL in-game WP:** a 2010-2020 shootout game's last rows now read near 0.5, as they do from 2021 on; its winner is
  the side with more shootout `GOAL` events in the pbp (the schedule's scores are a placeholder through 2023). (#1627)
