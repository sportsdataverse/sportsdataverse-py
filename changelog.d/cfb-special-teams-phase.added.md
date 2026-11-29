- **CFB:** `cfb_special_teams_phase` rates each team's punts, kickoffs, punt returns and kick returns as EPA per
  opportunity, shrunk toward the league mean of the phase by n / (n + k), with a per-game value per phase and their
  sum; field goals are rated as makes over expected per attempt with a beta-binomial prior per kicker. (#1377)
- **CFB:** the shrinkage constants come from `tools/fit_cfb_special_teams_phase.py` (2014-2023 split-half and
  kicker tables, committed as test fixtures). (#1377)
