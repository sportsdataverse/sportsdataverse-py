- **mbb/wbb ridge prior:** the last-season prior regresses each team toward its conference's mean last season
  (`COLLEGE_RIDGE_PRIOR_TARGET`); refit at men's lambda 400 r 0.6307, women's 200 r 0.6868. Holdout 2024-2026
  margin MAE against the league target: -0.036 men's, -0.022 women's. (#1477)
- **wbb preseason prior:** `PreseasonPrior.target="conference"` (holdout log loss -0.0013 on 2023-2026); the men's
  preseason prior keeps the league target. (#1477)
