- **Italian league:** `lba_calendar` takes a `stage` of the playoffs (5 quarterfinals, 6 semifinals, 7 finals); without
  a round it returns all of the stage's games. The 2023-24 playoffs number the games of every stage from 1, and the
  site answered "round 1" with the semifinals only: that call now raises `AssetFetchError` and asks for a stage. (#2046)
