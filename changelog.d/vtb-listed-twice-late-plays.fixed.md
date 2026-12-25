- **VTB box score:** `vtb_infobasket_box_score()` gives one row for a player the feed lists under two shirt numbers,
  with number and position null. A game whose two entries differ in anything else is refused. (#2041)
- **VTB play-by-play:** `vtb_infobasket_pbp()` leaves `play_second` null for a play the feed puts after the end of its
  period. Clock stops and corrections there keep the feed's time. (#2041)
