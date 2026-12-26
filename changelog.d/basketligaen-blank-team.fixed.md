- **Basketligaen:** `sportality_stats_info()` and `sportality_player_crosswalk()` no longer refuse a season in which the
  site lists a player without a club. In `sportality_stats_info()` the player's `info_team_*` columns are null, and
  a player row the site repeats cell for cell comes once. (#2096)
