- **NHL:** `nhl_skater_rapm` picks its ridge lambda by CV over whole games (stints when there is only one game) with
  fixed folds, not row-level random folds that split a game; ratings change (2024: lambda 100 -> 1000). (#1653)
