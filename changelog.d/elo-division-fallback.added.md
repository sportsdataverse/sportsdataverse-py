- **wexp Elo:** `EloConfig(fallback_group="division")` sends a team in a small or unlabelled conference to its
  division's mean before `init`; the variant matrix gains `prior="carryover_conference"`. CFB 2007-2025, two-fold CV,
  same settings: log loss -0.86 per 1000 games (95% CI -1.27 to -0.44), from the non-FBS games. (#1475)
