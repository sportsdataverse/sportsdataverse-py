- **NHL:** `build_stints` no longer reads goalies and strength off the NHL play-by-play's line-change rows, which carry
  a `game_id` since the December 2026 rebuild and put extra-attacker time under `5v5`. RAPM, unit ratings,
  special-teams value and WAR computed on the rebuilt files change; PWHL output does not. (#1900)
