- **NBA/WNBA:** lineup and impact points come from each play (`shot_value`, 1 for a made free throw), not the
  change in the feed's running score, which some rows file wrongly (0022500232, 0022600101); `nba_game_flow`
  sums the same points into its running score. (#1510)
- **NBA/WNBA:** the pbp lineup walks no longer seat a bench player on a technical or an ejection, match an ASCII
  `SUB:` name to its accented spelling, and never put one player in two slots (0022500595, 0022500314,
  0022600138); a slot they cannot fill stays empty and is logged. (#1510)
- **NBA/WNBA:** new `nba_lineup_totals_check` lists team-games whose five-man lineups do not add up to the team's
  points, possessions or minutes; `nba_impact_rows` warns `LineupTotalsWarning` naming them. (#1510)
