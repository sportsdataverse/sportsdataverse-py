- **NFL play-by-play:** in `build_pbp` / `shield_nfl_pbp`, and so `nfl_model_pbp`, a play that gained nothing has
  `yards_gained` 0 (2 on a good two-point try), as in nflverse, not null. A fourth-down incompletion now ends its
  drive and series in "Turnover on downs", which the null had hidden. (#1837)
- **NFL play-by-play:** a row with no possession team (END QUARTER, END GAME) has null `posteam_score`,
  `defteam_score` and `score_differential`, as in nflverse. It carried the away team's margin. (#1837)
- **NFL play-by-play:** a row with no possession team has null `posteam_timeouts_remaining` and
  `defteam_timeouts_remaining` too, and a delay notice no longer sets the `wpa` of the play before it. (#1837)
- **NFL.com-to-ESPN summary:** `statYardage` is the return on an interception, as at ESPN, and keeps the loss on an
  intentional grounding. (#1837)
