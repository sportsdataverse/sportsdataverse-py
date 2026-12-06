- **CFB:** `to_cfbfastr` carries the NCAA parser's scramble, run / pass direction, pass depth, air yards and
  play-text flags (breakups, hurries, kick events, review, timeout team, spike, targeting, laterals). (#1582)
- **CFB:** typed as ESPN's release (`replay_or_challenge` 0/1, `kickoff_tb` / `punt_tb` kick-only); a wiped-out
  run is no scramble; null flags stay null on the older grammar; declined fouls skip a reprinted play. (#1582)
