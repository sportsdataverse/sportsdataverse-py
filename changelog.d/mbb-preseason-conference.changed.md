- **mbb preseason prior:** the men's prior (`PRESEASON_PRIOR["mens"]`) regresses each team toward its conference's
  average last season (regression 0.8, was 0.9 toward the league); holdout log loss -0.0009. The women's keep the
  league target until their pregame calibration is refit with it. (#1480)
- **mbb preseason prior, in-season:** the prior is recomputed on every run, so 2027 outputs switch method from the next
  producer pin; nothing in the rated-prior output records which target built it. (#1480)
