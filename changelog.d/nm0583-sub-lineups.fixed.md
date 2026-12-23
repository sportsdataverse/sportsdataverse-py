- **On-court lineups drop the player who went off.** When a substitution spells a name differently from the box score,
  `players_on_court_from_pbp()` and `players_on_court_from_quarter_boxscores()` now match initials, suffixes and older
  names, or read the player from the next plays, instead of keeping the outgoing player on the floor. (#1847)
