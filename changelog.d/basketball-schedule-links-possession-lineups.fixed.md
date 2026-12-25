- **NBA / WNBA:** `nba_crosswalks_from_archive` / `wnba_crosswalks_from_archive` date a game by the team game log, the
  day it was played. The box score summary keeps a rescheduled game's first date, which left 11 NBA games of 2025-26
  unlinked or linked to the postponed listing. (#1947)
- **NBA / WNBA:** `attach_possession_lineups` takes the ten on the floor at a possession's first live action, not at a
  substitution or timeout logged before it: 5.5% of 2025-26 NBA possessions change. The game stints count a possession
  on its own ten, and published files change only when a season is rebuilt. (#1947)
- **NBA Stats:** a result set with a null or numeric header parses (`column_<position>` for a null one); it raised.
  (#1947)
- **NBA:** `build_play_context_shots` counts a putback only off an offensive rebound. A defensive rebound scored at the
  other end within two seconds was counted too (2.6% of 2025-26 putbacks). `is_second_chance_shot` also counts a shot
  after a team offensive rebound, as the possessions table does: about 15% more second-chance attempts. (#1947)
