- **CFB:** `load_cfb_matchup_features` (2014 on) and `load_cfb_matchup_line` (2015 on) load each FBS team's form before
  the game and the wide game-by-game table; `load_cfb_paper_index_games` loads the Paper Index per game. (#PRNUM)
- **NFL:** `load_nfl_team_box`, `load_nfl_adv_team` and `load_nfl_paper_index_games` load team boxes, the advanced
  box's team section and the Paper Index per game, 2002 on. (#PRNUM)
- **NFL / NBA / NHL:** daily snapshots kept since December 2026: `load_nfl_futures`, `load_nhl_futures`,
  `load_nfl_coaches`, `load_nfl_odds`, `load_nba_odds`, `load_nfl_yahoo_injuries` and `load_nfl_transactions`. (#PRNUM)
- **NBA / WNBA:** `load_nba_stats_gravity`, `load_nba_stats_leverage` and `load_wnba_stats_gravity` load the leagues'
  player gravity and leverage boards. (#PRNUM)
- **College:** `load_mbb_ncaa_tournament_games`, `load_wbb_ncaa_tournament_games` and four
  `load_ncaa_softball_*group*` loaders cover NCAA tournament games and softball conferences. (#PRNUM)
