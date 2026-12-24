- **CBA (China):** every box score, play-by-play and season-list wrapper works again. The host stopped accepting POST
  in late 2026, so 15 wrappers such as `cba_pbp` raised `AssetFetchError`; requests are now GET. (#1890)
- **EuroLeague and EuroCup:** `euroleague_pbp` numbers each overtime (`quarter` 5, 6, 7); all were 5. (#1890)
- **BBL (Germany):** team 2-point and field-goal totals are right for seasons up to 2016-17, where the source splits a
  team's 2-point shots over two fields. (#1890)
- **EASL:** `easl_pbp` has the game clock (`clock`, `clock_seconds`), which the server now sends. (#1890)
- **NBL, WNBL and NBL1 (Australia):** `nbl_rosetta_match_pbp` is in period order on every season, keeps a play the
  source lists twice once, and gives a null player to plays no player owns. (#1890)
- **NBL1:** the new `rosetta_player_id` holds the player id of 2021 to 2024 plays, which the box score lacks, and
  `nbl_rosetta_matches` drops a cross-league exhibition instead of refusing the season. (#1890)
- **B.League (Japan):** five more foul codes have names, such as `foul_coach_technical`, and `bleague_schedule` reads
  days with canceled games and the older short club names. (#1890)
- **Spain (FEB):** `feb_results` and `feb_standings` read the seasons whose table prints league points, such as
  Primera FEB 2019-20; `feb_standings` gains `league_points`. (#1890)
- **Denmark:** a fixture without a date no longer refuses a whole `sportality_schedule` season. (#1890)
- **BNXT (Belgium and the Netherlands):** a mislabeled period marker no longer refuses a game in
  `sportpress_game_film`; the docs say box scores and plays cover every season from 2021-22. (#1890)
- **Israel:** `ibba_games` gives no `segev_game_id` before 2020-21: those ids are gone or reused at Segev, so some
  returned another game's plays. `external_id` keeps the raw value. (#1890)
