- **PLL / soccer docs:** returns tables show the parsed types: PLL `start_time` is `Datetime` and `home_period_scores`,
  `away_period_scores` and `all_years` are `List` (were `String` / `Int64`); soccer summary `opponent` is `Struct`
  (was `Int64`) and is now described. Captured struct columns document as `Struct`. Parser output is unchanged. (#1500)
- **PFF / Statcast docs:** returns tables show the parsed types: `String` (were `List`) for PFF games `away_team`,
  `home_team`, `league`, `score`, leagues `seasons`, `week_groups`, `weeks`, players `draft`, `team`, franchise groups
  `heirarchy`, rushing direction `directions`; `List` (was `String`) for Statcast `linescore_innings`. (#1500)
