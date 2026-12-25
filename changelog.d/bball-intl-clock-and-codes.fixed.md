- **EuroLeague and EuroCup:** `euroleague_game_pbp` has `clock` and `clock_seconds`. The feed's `markertime` freezes
  its minute in EuroCup up to 2014-15 and prints exact minutes one too high up to 2015-16; it is unchanged. Both new
  columns are null where the feed does not settle the time. (#1932)
