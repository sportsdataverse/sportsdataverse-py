- **NHL:** `nhl_skater_rapm` picks its ridge lambda by cross-validation over whole games with fixed folds, not
  row-level random folds that split a game's stints; ratings change (2024: lambda 100 -> 1000). (#1653)
