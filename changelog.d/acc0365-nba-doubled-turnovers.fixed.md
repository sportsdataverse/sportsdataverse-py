- **NBA:** 2002-2012 team turnovers are right: ESPN's `total_turnovers` is twice `team_turnovers` there, and only boxes
  with no team turnover were repaired. Affects `team_game_rates`, `player_game_rates`, `nba_game_story` and
  `basketball_team_games`: turnover rate and pace come down, offensive rating and usage go up. (#1786)
- **NBA, WNBA:** the same repair no longer halves a right total in other seasons, where a team's player and team
  turnovers are equal (13 NBA and 6 WNBA team-games). (#1786)
