- **NFL (Fox):** runners, receivers, sackers and returners are read. Fox writes "D.Swift rushed right guard for 4
  yards. Tackled by H.Phillips at CHI 34."; the text is now put in the league's wording before it is parsed. (#1899)
- **NFL (CBS):** games from weeks 1 to 5 of 2021 parse, two-point tries stay with their touchdown, and an interception,
  a kickoff or a snap filed under the wrong drive goes to the club that had the ball. (#1899)
- **NFL (CBS):** a kickoff listed after its fumble or flag is a kickoff, with its kicking club and return yards, and an
  overturned two-point try keeps only its last ruling. (#1899)
- **NFL (CBS):** timeout and period rows no longer share an id or take the one after a touchdown, which made
  `split_pat_rows` raise an error. (#1899)
- **NFL (Yahoo):** the 2026 wording is read, "A.St. Brown" keeps his whole name, and a bad snap is a run from 2021.
  (#1899)
- **NFL (ESPN and every source):** names with a space after the initial ("T. Collins"), "5 Yard Rush" and "Pass From"
  scoring lines, full names in the league's wording, "rush over left end" runs, extra points in 2001-05, sacks for no
  gain, punt yards on a muff, and a run, pass or sack that stood under an added penalty are read. (#1899)
- **NFL (every source):** after a replay reversal the receiver and the punt distance come from the ruling that stands.
  (#1899)
- **NFL (NFL.com):** in older Chargers, Raiders and Rams games, filed under LAC, LV and LAR, a spot written
  "SD 35", "OAK 35" or "STL 35" is on that club's side of the field, and those clubs' fumble recoveries count. (#1899)
