- **ESPN NFL play text:** reads the full-name wording of 23 games of 2009-16 ("Kyle Orton pass complete to Miles
  Austin for 15 yards") and a No Play that ESPN's text cuts off. (#1928)
- **NFL names with a space** ("Jz. Rodgers", "Dam. Williams") are read whole, and a pass thrown from past the line is
  the run it ended, for every source. (#1928)
- **CBS NFL scores:** returns, safeties, blocked kicks and unnamed tries count for the club that scored. 71 of 2,406
  games of 2018-26 now end with the right score. 17 still don't, where CBS left out scoring plays. (#1928)
- **CBS NFL plays:** `statYardage` is ESPN's on sacks, interceptions and fumbled kick returns, plays listed without a
  snap are typed from their sentence, and games that state where a play ended start it where it began. A play that
  counted is no longer typed as a penalty because CBS lists the flag first (some 140 plays of 2020-26). (#1928)
- **NFL extra points** that a penalty wiped out no longer count as tried or made, and a club's code is no longer read as
  a receiver. (#1928)
