- **Paper Index:** `deserved_wins()` now returns `deserved_wins_sd`, the `sqrt(sum p(1 - p))` behind `luck_z`, so a
  team's deserved wins can be shown with the range chance alone gives (+-2 sd); the oracle fixtures are sha256-pinned to
  the values Game on Paper's own test pins, so a refit there fails that test until it is ported here. (#1456)
