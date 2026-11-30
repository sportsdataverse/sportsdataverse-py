- **Game story:** without win probability, the `deciding_score` moment is the winner's first score after it was last
  level or behind; an earlier lead the other side later tied or overturned is no longer picked (released NBA
  401616465 and WBB 401724564, whose running scores dip on stale rows). (#1388)
- **Game story:** rows without a `game_id` are dropped with one warning instead of becoming a game of their own, and
  every multi-key sort keeps input order on ties. (#1388)
