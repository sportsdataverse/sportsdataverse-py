- **NFL:** `get_2pt_probs` / `get_2pt_wp` (and `espn_nfl_pbp`'s try columns) value an overtime try with nflfastR's
  overtime model, not the regulation WP: it reproduces nflverse's try rows on the 7 overtime tries of 2025, and 6 of
  the 7 recommendations change. A game-ending touchdown has no try decision. (#1676)
