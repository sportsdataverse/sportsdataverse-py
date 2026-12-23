- **CBA (China):** every box score, play-by-play and season-list wrapper works again. The league's API stopped
  accepting POST in late 2026, so `cba_player_box`, `cba_pbp` and 13 more raised `AssetFetchError`; requests are now GET.
- **EuroLeague and EuroCup:** `euroleague_pbp` numbers each overtime (`quarter` 5, 6, 7 ...). All overtimes were 5.
- **BBL (Germany):** team 2-point and field-goal totals are right for seasons up to 2016-17, where the source splits a
  team's 2-point shots over two fields.
- **EASL:** `easl_pbp` has the game clock (`clock`, `clock_seconds`), which the server now sends.
- **NBL and WNBL (Australia):** plays the source lists twice (some 2016-17 games) are kept once; NBL1 2021-22 plays keep
  their player id, a placeholder id is no longer given as a player, and a WNBL team box sent with bare ids keeps them.
- **B.League (Japan):** the 2026-27 foul codes have names (`foul_flagrant`, `foul_disruptive`,
  `foul_technical_category_1`, `foul_bench_technical`), and `bleague_schedule` reads days with canceled games and the
  older short club names.
- **Spain (FEB):** `feb_results` and `feb_standings` read the seasons whose table prints league points, such as Primera
  FEB 2019-20 (`AssetFetchError` before); `feb_standings` gains `league_points`.
- **Denmark:** one fixture without a date no longer refuses a whole `sportality_schedule` season (2019-20).
