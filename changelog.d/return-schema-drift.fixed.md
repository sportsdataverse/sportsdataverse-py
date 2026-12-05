- **PLL / soccer docs:** returns tables show the parsed types: PLL `start_time` is `Datetime` and `home_period_scores`,
  `away_period_scores` and `all_years` are `List` (were `String` / `Int64`); soccer summary `opponent` is `Struct`
  (was `Int64`) and is now described. Captured struct columns document as `Struct`. Parser output is unchanged. (#1500)
- **PFF / Statcast docs:** returns tables show the parsed types: PFF games `away_team`, `home_team`, `league`, `score`
  and leagues `seasons`, `week_groups`, `weeks` are `String` (were `List`); Statcast schedule `linescore_innings` is
  `List` (was `String`). Parser output is unchanged. (#1500)
