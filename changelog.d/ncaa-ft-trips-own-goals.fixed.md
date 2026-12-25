- **MBB, WBB:** `parse_ncaa_bb_game_pbp` ends a possession at a trip's last free throw, not at one followed
  by a substitution, and reads an own goal after a turnover as two points for the other team.
  `fix_ft_trips=False` and `fix_own_goals=False` keep bigballR's rules. (#1988)
