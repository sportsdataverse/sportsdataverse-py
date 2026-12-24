- **NRL:** `nrl_match_timeline` returns a made field goal that NRL.com lists twice as one row, and its
  `game_seconds` is null, not 0, for events before 2013, which have no times. (#1917)
- **FotMob:** the docs say that FotMob may refuse calls (`matchDetails` answered HTTP 403 on 2026-12-23), and a
  403 from it is no longer retried. (#1917)
- **Soccer `commentary` docs:** the summary tables no longer say that `athlete_id` is always null. (#1917)
