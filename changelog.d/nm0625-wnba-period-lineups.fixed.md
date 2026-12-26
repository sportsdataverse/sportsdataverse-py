- **WNBA lineups start each period with the players on the floor.** Without a usable rotation, `wnba_on_court()` and
  `wnba_possessions()` inferred each period's five from its plays. From 2006 on they now read the raw store's
  period-start box scores (`boxscoretraditionalv3_period`) when it has them, and never request them from the site. Over
  the 2,534 stored games without a usable rotation, 17 team-periods in 17 games change; where the rotation can judge, 14
  team-periods get closer to it and none move away. `players_on_court_from_quarter_boxscores()` now ignores a period box
  score that the period's own plays contradict, and starts the first period with the listed starters when it has no box
  score of its own. That also covers `nba_possessions(lineup_source="quarter_box")`.
  (#2074)
- **Two more WNBA players hold one lineup spot, not two.** The plays of three 2013 games give Chelsea Hopkins another id
  than their box scores, and one 2008 play does the same to Val Berezhynska. (#2074)
