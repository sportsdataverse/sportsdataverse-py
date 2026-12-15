- **NFL:** `espn_nfl_pbp_nflverse` types every kickoff a penalty wipes out as nflverse's `kickoff` and sets
  `kickoff_attempt` 0 only on a "No Play" re-kick, as nflverse does; with `enrich=True` a touchdown row whose ESPN text
  carries its try is valued as the play it is (in overtime it was valued as a try). (#1675)
