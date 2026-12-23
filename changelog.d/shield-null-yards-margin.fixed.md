- **NFL play-by-play:** in `build_pbp` / `shield_nfl_pbp`, and so `nfl_model_pbp`, a play that gained nothing has
  `yards_gained` 0 (2 on a good two-point try), as in nflverse, not null. A fourth-down incompletion now ends its
  drive and series in "Turnover on downs", which the null had hidden. (#1837)
- **NFL play-by-play:** a row with no possession team (END QUARTER, END GAME) has null `posteam_score`,
  `defteam_score` and `score_differential`, as in nflverse. It carried the away team's margin. (#1837)
