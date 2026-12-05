- **Basketball:** `parse_ncaa_bb_game_pbp` (MBB and WBB) gains the ESPN release's descriptor columns, read
  from the LiveStats tokens and bigballR's event types, plus `is_one_and_one` and `foul_tech_class`; steals
  and blocks link to their turnover and shot. The frame grows from 44 to 96 columns. (#1533)
