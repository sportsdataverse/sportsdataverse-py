- **NBA:** `nba_game_report` reads an NBA.com Inside the Game blueprint report (2026-27 on, preseason included):
  every shot with its closest defender, contest attributes and expected FG%, the gravity / leverage / defensive
  spotlights, defining moments and top sets. A game without a report returns empty frames. (#1599)
- **NBA:** `nba_game_report(pregame=True)` reads the pregame report (starters, injuries, players to watch, team
  matchup and leaders, keys to the game), served only before tip-off. (#1599)
- **NBA:** `nba_game_reports` stacks many games or a season, `nba_game_report_game_ids` lists a season's games
  from stats.nba.com's schedule, and `parse_nba_game_report` parses a saved page. (#1599)
