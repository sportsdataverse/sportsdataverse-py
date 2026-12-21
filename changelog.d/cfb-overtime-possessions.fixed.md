- **CFB:** in overtime, `period` is the overtime of the row's possession where ESPN files later overtimes as period 5,
  so it can differ from `period.number` (ESPN's label, kept) and step back along the rows: Kennesaw State's last
  fourth down at UTEP (2024) read as the first overtime, -0.48 WPA; it reads -0.07. (#1731)
- **CFB:** an overtime two-point try ESPN files with no team takes the scoring summary's team, else its drive's;
  5 of 762 overtime games 2004-26 credited a try to the wrong team (401426542: Houston's winning try, UTSA's). (#1731)
- **CFB:** `two_point_attempt` counts every two-point shootout attempt; matching text and period label dropped 9 of
  401628439's 12. (#1731)
- **CFB:** a stale copy of an overtime drive filed under an earlier period, its snaps repeating the drive's later
  snaps word for word, is dropped (401282717: a false start, a completion and a run that never happened, ahead of
  the first overtime). (#1731)
- **CFB:** an offense's own fumble recovered for a touchdown that ESPN types as the defense's return is the offense's
  "Fumble Recovery (Own) Touchdown" (400869820's tying overtime score read EPA -12.06; it reads 1.94). (#1731)
- **CFB:** in overtime a touchdown, field goal try or try ends the fixed drive, so the team that went second in one
  overtime and first in the next has two fixed drives, not one (400869820's Louisiana). (#1731)
- **CFB:** `create_drive_summary` books an overtime-only drive to its plays' overtime with no time of possession;
  ESPN stamps some 15:00 (401677087: 3,846 s of possession in a 3,600 s game) or starts them in regulation. (#1731)
