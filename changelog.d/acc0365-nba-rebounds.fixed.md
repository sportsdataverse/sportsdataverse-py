- **NBA:** 2007-08 regular-season rebounds are read from the right columns. ESPN files them one column over, which put
  offensive rebounding near 42%. Affects `team_game_rates`, `basketball_team_games`, `nba_game_story`,
  `official_game_rows` and the box-score team ratings. (#1786)
- **NBA:** `orb_pct` and `drb_pct` are no longer null before 2020-21; ESPN's total also counts team rebounds, which
  the old rule read as a broken split. (#757, #1786)
- **NBA, WNBA:** `reb` in `basketball_team_games` is offensive plus defensive rebounds, the same in every season.
  (#1786)
