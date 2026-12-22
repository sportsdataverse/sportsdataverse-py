- **NBA:** `team_game_rates`, `player_game_rates`, `basketball_team_games` and `nba_game_story` read the right team
  turnovers for 2002-2012, where ESPN's `total_turnovers` is twice `team_turnovers`. Only boxes with no team turnover
  were repaired before, so about 47% of those seasons' team rows kept the doubled count (21.5 turnovers a game instead
  of 14.4 in 2005): turnover rate and pace were too high, and offensive rating and usage too low. The repair now
  applies to those seasons only: it also halved the right total of up to three team-games in some seasons whose player and team
  turnovers are equal (NBA and WNBA).
