- **CFB play-by-play:** `xp_kicker_player_id` no longer carries the other team's kicker where ESPN's `patScorer` is
  wrong (10 of 73,366 extra points of 2014-2026, all in 2026). The id becomes that of the kicker the play text names,
  or null when no single kicker of the game matches, so `st_kickers` files the try under the right player. (#2108)
