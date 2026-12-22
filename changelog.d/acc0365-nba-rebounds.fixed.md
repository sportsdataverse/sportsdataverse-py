- **NBA:** rebounds of the 2007-08 regular season are read from the right columns. ESPN files them one column over in
  all 2,460 of those team boxes (team rebounds under `offensive_rebounds`, offensive under `defensive_rebounds`), which
  put offensive rebounding near 42% and added about 3 possessions a game. `team_game_rates`, `basketball_team_games`,
  `nba_game_story`, `official_game_rows` and the box-score team ratings now use the real counts, which match the player
  boxes in over 99.7% of team-games.
- **NBA:** `orb_pct` and `drb_pct` are no longer null before 2020-21. The rule read a total that also counts team
  rebounds as a broken split; both columns match the player boxes in every season but 2007-08, now repaired (#757).
  In `basketball_team_games`, NBA and WNBA `reb` is offensive plus defensive rebounds, so it means the same in every
  season.
