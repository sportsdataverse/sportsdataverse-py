- **NBA, WNBA, MBB, WBB:** `espn_<lg>_pbp` lets the play text decide the event when ESPN's `type_text`
  disagrees with it, as in 41 WNBA games of 2012 and 244 MBB games of 2018. (#1838)
- **NBA, WNBA, MBB, WBB:** `espn_<lg>_pbp` keeps the name the text gives a player the box score leaves out,
  and no longer credits the second player when ESPN drops the first. (#1838)
- **NBA, WNBA, MBB, WBB:** `violation_type` reads kicked ball, delay of game, lane, jump ball and illegal
  defense from the text. Published releases change only when they are next rebuilt. (#1838)
