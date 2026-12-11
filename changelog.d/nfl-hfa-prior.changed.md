- **NFL:** early-season `nfl_ratings` vintages move and final ratings don't: the `adj_*` / `fei_*` home-field term is
  pulled toward the prior seasons' mean (`season_hfa_prior`, `NFL_SEASON_HFA`) with a weight that tapers to exactly
  0 once the regular season is played (`hfa_prior_weight`), so a full season is the free fit. (#1625)
- **NFL:** `RatingsConfig.hfa_prior_games` / `hfa_prior_seasons` / `hfa_prior_taper` set the prior (2048 / 3 / 0.1;
  0 games fits freely); `efficiency_ratings` / `fei_ratings` take `hfa_prior=` and fit freely by default. (#1625)
- **NFL:** the QB layer's base arm (`nfl_qb_layer`) uses the same tapered prior as `nfl_ratings`. (#1625)
- **Common:** `opponent_adjusted_ridge` gains `home_prior`, the value a penalized home term shrinks toward. (#1625)
