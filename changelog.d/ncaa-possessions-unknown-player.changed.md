- **MBB/WBB:** `ncaa_mbb_possessions` and `ncaa_wbb_possessions` keep a possession whose five is not fully
  known, with the unknown slots null, so points add up to the final; `drop_unknown_players=True` drops it,
  as bigballR does. (#1782)
