- **CFB:** `cfb_game_story(pbp, schedule=...)` tells a game whose plays stop before the fourth quarter short of its
  final on the schedule's final (matched by team id) when a play carries an EPA, flagged by the new
  `summary.pbp_partial` (false in every other league's game story); the old feed's stubs stay dropped. (#1676)
