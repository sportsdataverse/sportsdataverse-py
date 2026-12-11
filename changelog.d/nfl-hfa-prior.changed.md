- **NFL:** `nfl_ratings` shrinks the home-field term of its `adj_*` and `fei_*` fits toward the games-weighted mean
  of the prior seasons' full-season fits (`season_hfa_prior`, `NFL_SEASON_HFA`), so an early vintage no longer
  takes its home edge from one or two weeks of games; a full season keeps about 69% of its own. (#1622)
- **NFL:** `RatingsConfig.hfa_prior_games` / `hfa_prior_seasons` set the shrink (0 games fits freely);
  `efficiency_ratings` / `fei_ratings` take `hfa_prior=` and fit freely by default. (#1622)
- **Common:** `opponent_adjusted_ridge` gains `home_prior`, the value a penalized home term shrinks toward. (#1622)
