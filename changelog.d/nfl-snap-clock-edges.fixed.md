- **NFL:** `NFLPlayProcess(snap_clocks=)` takes float ids and skips entries it cannot use. A score that is the newest
  live play still ends at ESPN's clock. A score filed under the end-of-period row starts at its snap, and the play above
  that row ends there and not at 0:00, which corrects its EPA. (#2176)
