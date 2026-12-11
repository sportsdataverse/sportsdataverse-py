- **NFL:** early-season `nfl_ratings` vintages move and final ratings don't: the `adj_*` / `fei_*` home-field term is
  pulled toward the prior seasons' mean (`season_hfa_prior`, `NFL_SEASON_HFA`) with a weight that falls with the
  regular-season games played to exactly 0 at the last one (`hfa_prior_weight`); a full season is the free fit. (#1625)
- **NFL:** `RatingsConfig.hfa_prior_games` / `hfa_prior_seasons` / `hfa_prior_taper` set the prior (4096 / 3 / 2;
  0 games fits freely); `efficiency_ratings` / `fei_ratings` take `hfa_prior=` and apply its weight untapered, and
  fit freely by default. (#1625)
- **NFL:** the QB layer's base arm (`nfl_qb_layer`) uses the same tapered prior as `nfl_ratings`. (#1625)
- **Common:** `opponent_adjusted_ridge` gains `home_prior`, the value a penalized home term shrinks toward. (#1625)
