- **wexp Elo:** `EloConfig(season_start_group="conference")` regresses a returning team toward its conference's mean at
  season start, with conferences under `MIN_GROUP_SIZE` (7) teams on the league mean; the default keeps the league mean.
  CFB 2007-2025, two-fold CV: log loss -7.1 per 1000 games (95% CI -9.3 to -5.0), better in 18 of 18 seasons. (#1472)
