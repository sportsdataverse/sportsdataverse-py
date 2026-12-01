- **CFB pbp (2025 on):** ESPN's `fumbler` fills `fumble_player_id` only where the play text agrees (same surname: ESPN's
  id, the text's name), or where the text names no fumbler and ESPN's fumbler is not also its recoverer. (#1443)
- **CFB pbp (2025 on):** ESPN's `recoverer` copy of the fumbler is dropped when the text's first "recovered by ... #NN"
  names someone else (or the play is `Fumble Recovery (Opponent)`); real self-recoveries keep ESPN's id. (#1443)
- **CFB pbp:** the recovered-by capture anchors on the jersey: a full name is never cut, a team ("NC St.") is never
  the player; a 2025 completed pass's fumbler filed as the passer is dropped. (#1443)
