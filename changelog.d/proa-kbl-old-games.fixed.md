- **ProA:** many games that were refused are read now. In 2015-16 the site sends the last plays a second time after the
  final whistle; the copy is left out. Plays of no team, such as some turnovers, have a null `side` and `team_id`.
  Updates of another live game no longer break a game's history when they carry its id as a number. (#2162)
- **ProA:** an old game without a final whistle counts as finished when its last period has ended and the score is not
  tied. A game is refused when more than 1 in 20 of its shots and free throws, without that copy, come twice. (#2162)
- **KBL:** `kbl_player_box()` and `kbl_team_box()` serve games before 2006-07 whose text-cast is empty or partial, when
  the points add up to the final score. Their plays stay refused. (#2162)
