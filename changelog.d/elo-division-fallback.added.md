- **wexp Elo:** `EloConfig(fallback_group="division")` sends a team in a small or unlabelled conference to its
  division's mean before the league mean; the variant matrix gains `prior="carryover_conference"`. CFB 2007-2025,
  two-fold CV: log loss -1.3 per 1000 games (95% CI -2.0 to -0.6) against the league fallback. (#1475)
