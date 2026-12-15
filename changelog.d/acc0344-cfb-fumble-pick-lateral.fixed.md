- **CFB:** a pick whose returner fumbled, typed a fumble recovery, is an interception (`int`) and an attempt, not a
  completion: 19 rows of the 2004-2025 `espn_cfb_pbp` release (2005: 11, 2025: 8). `EPA` turns on one, 252740142005,
  where the defense kept the ball. (#1675)
- **CFB:** a strip-sack typed "Fumble Recovery (Opponent) Touchdown" is a pass and a sack (2 release rows, 2011).
  (#1675)
- **CFB:** `yds_receiving` stops at a lateral after the catch ("for 12 yards ... lateral to X for 3 yards loss" is 12,
  not -3): 54 release rows, 2006-2025; 13 whose catch states no yards go null, not a later clause's 0. (#1675)
