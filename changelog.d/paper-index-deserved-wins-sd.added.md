- **Paper Index:** `deserved_wins()` now returns `deserved_wins_sd`, the `sqrt(sum p(1 - p))` behind `luck_z`, so a
  team's deserved wins can be shown with the range chance alone gives (+-2 sd); the oracle fixtures are sha256-pinned
  in step with Game on Paper's, so an upstream refit cannot go unported. (#1456)
