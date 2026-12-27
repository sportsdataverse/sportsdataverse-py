# NHL player projection fixtures

For `tests/nhl/test_nhl_player_projection.py`. Built 2026-12-26 from the `nhl_skater_boxscores` release of
`sportsdataverse/sportsdataverse-data`, read with `load_nhl_skater_boxscores`.

- `skater_boxscores_sample.parquet`: every row (108) and column of three 2025-26 games: 2025020001 (CHI at FLA) and
  2025020002 (regular season) and 2025030411 (playoffs, which the projection must not read).
- `skater_seasons_2010_2027.parquet`: `skater_seasons()` of every season from 2009-10 to 2025-26 and of 2026-27 up to
  December 22, 2026: 16,221 skater seasons. The test fits the constants again from it and scores them on seasons the fit
  did not use. `age_2010` is the skater's age in whole years on October 1, 2009, from the NHL's bios report; birth dates
  are not kept.
