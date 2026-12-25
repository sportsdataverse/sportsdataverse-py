- **B.LEAGUE:** `bleague_schedule` reads days with upcoming games again; it took their ticket links for games. All-Star
  weekend games are rows with the printed team names and null club ids, not a failed day. (#2029)
- **KBL:** the shot chart of a game that files a player under a third club is no longer refused. He gets the club of the
  box score if his makes and attempts are the same there. (#2029)
- **Danish league:** `sportality_pbp` reads a game in which a team rebound names a player of the other team. The rebound
  stays with its team, without the name, as in the box score. (#2029)
