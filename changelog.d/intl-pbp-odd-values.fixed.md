- **International basketball plays:** one odd value in a feed no longer empties the whole table without an error.
  A list or object among a column's plain values is null, with a warning, and every row stays
  (`vtb_infobasket_pbp()`, `nbl_rosetta_match_pbp()` and the other VTB, NBL, LBA, KZS and FIBA readers). (#2051)
- **NBL, WNBL, NBL1:** `nbl_rosetta_match_pbp()` reads a period or `action_id` sent as text like a number, and keeps a
  repeated play once when its copies differ only in that. A season with a malformed organization code raises
  `AssetFetchError` instead of `TypeError`. (#2051)
- **Spain (FEB):** `feb_overview()` leaves a missing quarter score empty (`"16-"`) instead of writing "None". (#2051)
- **Genius game aliases** (`esake_pbp()` and the like): a match page that came back empty is asked for again on the next
  call, not remembered for an hour. (#2051)
- **BNXT League:** `sportpress_game_box()` and `sportpress_game_film()` refuse a game of another competition even when
  its page has no content (HTTP 204), instead of returning an empty frame. (#2051)
- **Docs:** the Israeli `ibba_segev_*` game ids come from `ibba_games()` from 2020-21, not 2025-26, and the FEB club and
  team codes are described by what is known (null in 2020-21, filled in 2026-27). (#2051)
