- **NBA tracking value:** `nba_tracking_shot_diet_value()` joins catch-&-shoot and pull-up on season, player
  and team ids, so a player stats.nba spells two ways (2017 "Bobby Portis" / "Bobby Portis Jr.") is one row
  with a `shot_diet_delta`, not two half-null rows. (#1657)
