- **NFL:** the Shield pbp build reads an all-null input (polars 2's `Null` dtype, e.g. `down`, `desc`,
  `fixed_drive_result`, `game_half`, a crew name) as a typed null instead of raising; so do the shared football
  play and possession flags (`start.down`, `drive.result`, `pos_score_diff_start`). (#1624)
