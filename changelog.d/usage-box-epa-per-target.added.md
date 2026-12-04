- **Football usage box:** `player_usage` and `position_group_usage` gain `rush_epa` / `target_epa` (the two halves of
  `epa`) and `epa_per_rush` / `epa_per_target`, CFB and NFL; `aggregate_usage_box` recomputes them, null for a
  season row with a game built before the split (and absent when no frame in the call carries it). (#1486)
