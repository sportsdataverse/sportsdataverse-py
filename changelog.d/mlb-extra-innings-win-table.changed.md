- **MLB:** `build_we_table` and `leverage_index` keep extra innings (`inning_capped` 10) apart from
  the 9th, and seven-inning games (`scheduled_innings` 7) apart from nine-inning ones;
  `leverage_index` needs `results=` with a table that holds both. (#2154)
