- **CFB:** `to_cfbfastr` carries the NCAA parser's scramble, run / pass direction, pass depth, air yards and
  play-text flags (breakups, hurries, kick events, review, timeout team, spike, targeting, laterals). (#1582)
- **CFB:** its `penalty_declined` / `penalty_offset` read the parser's flags, which skip a reprinted original play;
  null flags stay null on the older grammar, not False. (#1582)
