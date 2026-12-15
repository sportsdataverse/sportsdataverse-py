- **CFB:** `load_cfb_injuries()` loads the `espn_cfb_injuries` release: ESPN's college injury list as captured
  daily since 2026-09-03, one row per listed injury per `as_of_date`. (#1663)
- **NBA:** loaders for the `nba_current_impact`, `nba_shot_value`, `nba_tracking_value`, `nba_playtype` and
  `nba_play_context` releases: `load_nba_current_impact()`, `load_nba_shot_value()`, `load_nba_shot_xfg()`,
  `load_nba_tracking_value()`, `load_nba_playtype()` and `load_nba_play_context_{team,lineup,player,shots}()`. (#1663)
- **WNBA:** `load_wnba_current_impact()`, `load_wnba_shot_value_players()`, `load_wnba_shot_value_teams()` and
  `load_wnba_playtype_impact()` load the `wnba_current_impact`, `wnba_shot_value` and `wnba_playtype_impact`
  releases. (#1663)
