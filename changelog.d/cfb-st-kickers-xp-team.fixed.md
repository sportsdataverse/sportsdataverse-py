- **CFB and NFL usage box:** `st_kickers` files the extra point after a return touchdown under the team that
  scored it, not the opponent, so a kicker no longer gets a second row on the other team. The NFL's
  `xp_kicker_player_id` on those plays, null before, is now looked up on the scoring team. (#1677)
