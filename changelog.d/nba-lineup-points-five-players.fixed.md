- **NBA/WNBA:** lineup and impact points come from each play (`shot_value`, 1 for a made free throw), not the
  change in the feed's running score, which some rows file wrongly (0022500232, 0022600101); `nba_game_flow`
  sums the same points into its running score. (#1510)
- **NBA/WNBA:** `nba_impact_rows` now reads the pbp's `event_type`, `team_id` and `shot_value`, and `nba_score_rows`
  its `shot_value`: a caller passing a narrower column set must add them. (#1510)
- **NBA/WNBA:** in a released pbp whose `order_index` predates the event-order repair, free throws logged
  before a substitution can sit after it and now go to the lineup after it (0022500013, 0022500775); a republish
  fixes them. (#1510)
- **NBA/WNBA:** the pbp lineup walks no longer seat a bench player on a technical or an ejection, match an ASCII
  `SUB:` name to its accented spelling (an unmatched name is logged), and never put one player in two slots
  (0022500595, 0022500314, 0022600138); a slot with no safe filler stays empty and its actions are logged. (#1510)
- **NBA/WNBA:** new `nba_lineup_totals_check` lists team-games whose five-man lineups do not add up to the team's
  points, possessions or minutes; `nba_impact_rows` warns `LineupTotalsWarning` naming them. A period with no 0:00
  row still counts its full length. (#1510)
