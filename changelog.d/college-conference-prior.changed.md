- **mbb/wbb ridge prior:** the last-season prior regresses each team toward its conference's mean last season
  (`COLLEGE_RIDGE_PRIOR_TARGET`; the independents never form a conference); refit at men's lambda 400 r 0.6307,
  women's 200 r 0.6868. Holdout 2024-2026 margin MAE against the league target: -0.036 / -0.022. (#1477)
- **mbb/wbb preseason prior:** `preseason_prior(target="conference")` is available; both leagues keep the league
  target until the pregame calibration is refit on it. (#1477)
