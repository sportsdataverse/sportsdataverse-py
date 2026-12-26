- **NBA / WNBA:** `nba_decay_rapm(asof=...)` fits at the league's fixed `rapm_penalty`, not a cross-validated grid
  that grew with the possession count, so dated ratings change; `alphas=oracle_rapm_alphas(n)` restores the grid.
  Without `asof` the ratings are the same, solved exactly: five NBA seasons no longer need 20 GB. (#2109)
