- **Italian league:** `lba_calendar` of a finished regular season, asked without a round, now says that a round is
  needed, and its raw answer lists the rounds. Both looked as if the season had no games. (#2033)
- **B.LEAGUE:** `bleague_schedule` raises `NoDataError` for an event that was not held that season, and reads days with
  a team that is not known yet (未定), which has a null club id. (#2033)
- **KBL:** `kbl_shots` gives every player the club of the box score. The chart can file a player who moved under his
  former club, also when that is the opponent. This costs one more request per game, also for
  `kbl_score_track` and `kbl_game_leaders`, which read the same answer. (#2033)
- **KBL:** `kbl_pbp` leaves `clock_seconds_left` empty where the site gives more time than the period has. (#2033)
