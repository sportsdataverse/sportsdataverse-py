- **MBB / WBB:** `load_mbb_team_adjustment_ledger` (2005+) and `load_wbb_team_adjustment_ledger` (2017+) load how each
  game adds up to a team's season AdjEM. `main_group=True` and `team_names=True` on `mbb_adjustment_ledger` and its
  women's twin leave out teams with no schedule link to the rest and add display names. (#1784)
