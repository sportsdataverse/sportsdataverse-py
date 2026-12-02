- **College pregame projections:** the women's `rated_home_prob` is now `Phi(1.1603 * exp_home_margin / margin_sd)`
  (`PREGAME_PROB_CALIBRATION`); it was under-confident (pre-registered 2026 holdout: slope 1.23 -> 1.04, log loss
  -0.0035). The men's number, margins, ratings and the pbp `pregame_home_prob` are unchanged. (#1458)
