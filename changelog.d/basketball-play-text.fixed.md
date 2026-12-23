- **NBA, WNBA, MBB, WBB:** `espn_<lg>_pbp` lets the play text decide the event, and its players, when ESPN's
  `type_text` disagrees with it, as in 41 WNBA games of 2012 and 244 MBB games of 2018. (#1863)
- **NBA, WNBA, MBB, WBB:** `espn_<lg>_pbp` keeps the name the text gives a player the box score leaves out,
  and no longer credits the second player when ESPN drops the first. (#1863)
- **NBA, WNBA:** `is_steal` and `is_live_ball_turnover` count "X lost ball turnover Y", about 190 steals an NBA
  season from 2013 to 2018. (#1863)
- **NBA, WNBA, MBB, WBB:** `violation_type` and `turnover_type_std` read more kinds, such as kicked ball, delay of
  game and illegal screen. Published releases change only when they are next rebuilt. (#1863)
- **MBB, WBB:** possessions no longer count a foul as one: through 2013 ESPN types "Foul on X" as "Foul Turnover",
  which gave 24% to 40% too many (`possession_number`, the splits, second-chance and EPV inputs). (#1863)
- **NBA, WNBA, MBB, WBB:** `player_game_splits` keeps one player order for a game without a player box. (#1863)
