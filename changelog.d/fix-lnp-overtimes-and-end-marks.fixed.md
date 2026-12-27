- **Italy Serie A2 (`lnp`):** `lnp_pbp` returns finished games whose period line merges or leaves out overtimes, or
  whose plays lack the end mark, once the box score (and for the end mark the schedule) proves them. (#2197)
- **Italy Serie A2 (`lnp`):** `overtimes` in `lnp_game` counts overtimes that the period line merges or leaves out,
  and a finished game whose period line lost a quarter is returned without that line. (#2197)
