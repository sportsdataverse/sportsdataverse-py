- **NFL:** the `NFLPlayProcess` frame adds ESPN-id `{slot}_player_id` / `_player_name` for the tackle slots, `penalty`,
  `td`, `blocked` and the SDV-only `holder` / `long_snapper`, from ESPN's participants via the view's rules. (#1415)
- **NFL:** `fumble_player_*` takes ESPN's fumbler first and the text no longer names the forcer: every fumble whose
  ruling stands has an id on 48 2025-26 games (was 80% of fumble plays). (#1415)
