- **NFL play frame:** `NFLPlayProcess.plays_frame` gains nflfastR's `out_of_bounds` and `replay_or_challenge` (Int8)
  and `replay_or_challenge_result` (String), from the helper the nflverse view runs on the same text, so the two
  agree on every play row. ESPN's text has the wording from 2008 on; earlier games read 0. (#1515)
