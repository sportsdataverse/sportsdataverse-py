- **CBA (China):** every box score, play-by-play and season-list wrapper works again. The league's API stopped
  accepting POST in late 2026, so `cba_player_box`, `cba_pbp` and 13 more raised `AssetFetchError`; requests are now GET.
- **EuroLeague and EuroCup:** `euroleague_pbp` numbers each overtime (`quarter` 5, 6, 7 ...). All overtimes were 5.
- **BBL (Germany):** team 2-point and field-goal totals are right for seasons up to 2016-17, where the source splits a
  team's 2-point shots over two fields.
- **EASL:** `easl_pbp` has the game clock (`clock`, `clock_seconds`), which the server now sends.
- **NBL, WNBL and NBL1 (Australia):** `nbl_rosetta_match_pbp` is in period order on every season; older games mixed the
  quarters. Plays the source lists twice (some 2016-17 games) are kept once, the id stamped on plays no player owns is
  null, and the new `rosetta_player_id` holds the player id of NBL1 2021 to 2024 plays (the box score lacks it). A team
  box sent with bare ids keeps them.
- **B.League (Japan):** five more foul codes have names (`foul_coach_technical`, `foul_bench_technical`, and
  `foul_flagrant`, `foul_disruptive` and `foul_technical_category_1` from 2026-27), and `bleague_schedule` reads days
  with canceled games and the older short club names.
- **Spain (FEB):** `feb_results` and `feb_standings` read the seasons whose table prints league points, such as Primera
  FEB 2019-20 (`AssetFetchError` before); `feb_standings` gains `league_points`.
- **Denmark:** one fixture without a date no longer refuses a whole `sportality_schedule` season (2019-20).
- **BNXT (Belgium and the Netherlands):** a mislabeled period marker no longer refuses a game in `sportpress_game_film`.
  The docs now say that box scores and plays cover every season from 2021-22.
- **NBL1:** `nbl_rosetta_matches` drops a cross-league exhibition instead of refusing the season (NBL1 2026).
- **Israel:** `ibba_games` gives no `segev_game_id` before 2020-21: those ids are gone or reused at Segev, so
  some returned another game's plays. `external_id` keeps the raw value.
