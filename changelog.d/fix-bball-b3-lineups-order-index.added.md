- **NBA/WNBA/G League:** the on-court lineup frames (`LINEUPS_SCHEMA`, the `{nba,wnba}_stats_game_lineups` releases)
  carry the pbp's `order_index`, the row key: `action_number` repeats on paired events (block + miss, steal +
  turnover), so a join on it multiplied those rows. (#1621)
