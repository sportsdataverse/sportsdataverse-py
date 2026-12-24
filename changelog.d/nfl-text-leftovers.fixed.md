- **ESPN NFL play text:** reads the full-name wording of 23 games of 2009-16 ("Kyle Orton pass complete to Miles
  Austin for 15 yards") and a No Play that ESPN's text cuts off. (#PRNUM)
- **NFL names with a space** ("Jz. Rodgers", "Dam. Williams") are read whole, and a pass thrown from past the line is
  the run it ended, for every source. (#PRNUM)
- **CBS NFL scores:** returns, safeties, blocked kicks and unnamed tries count for the club that scored. 66 of 2,406
  games of 2018-26 now end with the right score, and 22 still miss a scoring play in CBS's own data. (#PRNUM)
- **CBS NFL plays:** `statYardage` is ESPN's on sacks, interceptions and fumbled kick returns, plays listed without a
  snap are typed from their sentence, and games that state where a play ended start it where it began. (#PRNUM)
