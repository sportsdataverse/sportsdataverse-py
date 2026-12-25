- **NFL:** `espn_nfl_pbp` reads surnames of two or three words in ESPN's 2002-2004 text ("Antwaan Randle El (PIT)"), so
  224 runs, punt returns and kick returns get their player, and 25 recoveries name the right one. (#1969)
- **NFL:** punt and kick returns get a returner when the text has no gain (452 punts, 2002-2004), ends at midfield (239
  returns, 2005-2026) or is written out in full (143 returns, 2009-2013). (#1969)
- **NFL:** a CBS kickoff listed with only the fumble that ended it is a kickoff again, a return that starts with the
  returner's own muff keeps its yards, and an overturned extra point keeps only its last ruling. (#1969)
