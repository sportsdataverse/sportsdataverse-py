- **NBA and WNBA:** `{nba,wnba}_player_factor_rapm` also split `o_rapm` / `d_rapm` by transition: how often, scoring in
  transition and scoring the rest of the time, each with ranks and a standard error (32 new columns, 103 in all). Null
  for a season whose possessions carry no `is_transition`. Scoring in transition barely repeats year to year. (#PRNUM)
