- **PLL / soccer docs:** returns tables show the parsed types: PLL `start_time` is `Datetime` and `home_period_scores`,
  `away_period_scores` and `all_years` are `List` (were `String` / `Int64`); soccer summary `opponent`, ESPN's nested
  team Struct, was listed as `Int64` and is now described. Parser output is unchanged. (#1500)
