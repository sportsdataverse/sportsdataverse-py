- **Basketball:** the ESPN pbp (through `enrich_release_pbp`) and `parse_ncaa_bb_game_pbp` gain the possession context:
  start type, ATO, seconds into the possession, putback, and-one, free-throw trip id and kind, end-of-period heave and
  clutch; ESPN adds its `possession_number` and `offense_team_id`. (#1553)
