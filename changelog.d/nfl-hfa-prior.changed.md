- **NFL:** in-season `nfl_ratings` vintages move (most early) and final ratings don't: the `adj_*` / `fei_*` home
  term is pulled toward the prior seasons' mean (`season_hfa_prior`) with a weight that falls with the regular-season
  games played to exactly 0 at the last one (`hfa_prior_weight`); a full season is the free fit. (#1625)
- **NFL:** `RatingsConfig.hfa_prior_games` / `hfa_prior_seasons` / `hfa_prior_taper` set the prior (4096 / 3 / 2;
  0 games fits freely); `efficiency_ratings` / `fei_ratings` take `hfa_prior=` and apply its weight untapered, and
  fit freely by default. (#1625)
- **NFL:** the QB layer's base arm (`nfl_qb_layer`) uses the same tapered prior as `nfl_ratings`. (#1625)
- **Common:** `opponent_adjusted_ridge` gains `home_prior`, the value a penalized home term shrinks toward. (#1625)
- **NFL:** published `nfl_ratings_weekly` vintages keep the free home term until that release is rebuilt; the
  `fit_pregame` spine constants, the QB layer and `nfl_player_props` read those ratings. (#1625)
