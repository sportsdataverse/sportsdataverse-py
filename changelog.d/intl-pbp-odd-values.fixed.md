- **VTB, NBL, LBA, KZS, FIBA, HockeyAllsvenskan and Liiga readers:** one odd value in a feed no longer empties the
  whole table without a word. A list or object where a plain value belongs is null and every row stays; a body that
  still can't be read gives an empty table. Both come with a warning that names the game. (#2051)
- **VTB United League:** `vtb_infobasket_pbp()` and `vtb_infobasket_game_staff()` keep the player and the team when a
  list sits where an id belongs elsewhere in the game; ids may come as numbers or as text (`"12"`, `"12.0"`). (#2051)
- **NBL, WNBL, NBL1:** `nbl_rosetta_match_pbp()` reads a period or `action_id` sent as text like a number (`"5.0"` is
  5), keeps a repeated play once when its copies differ only in that, and reads a home team sent as its id alone. An
  `action_id` that is no whole number is null, with a warning. (#2051)
- **NBL1:** `nbl_rosetta_next_matches()` gives a team's division and conference by name (`"South Men"`, not
  `{"South Men"}`). (#2051)
- **NBL, WNBL, NBL1:** a season with a malformed organization code raises `AssetFetchError` instead of
  `TypeError`. (#2051)
- **Spain (FEB):** `feb_overview()` leaves a missing quarter score empty (`"16-"`) instead of writing "None". (#2051)
- **Genius game aliases** (`esake_pbp()` and the like): a match page that came back empty or without a competition
  name is asked for again on the next call, not remembered for an hour. (#2051)
- **BNXT League:** `sportpress_game_box()` and `sportpress_game_film()` refuse a game of another competition even when
  its page has no content (HTTP 204), instead of returning an empty frame. A finished game sent without its
  competition is asked for again on the next call. (#2051)
- **BNXT League:** one malformed `side` in `sportpress_schedule()` no longer empties the schedule. (#2051)
- **Docs:** the Israeli `ibba_segev_*` game ids come from `ibba_games()` from 2020-21, not 2025-26, and the FEB club and
  team codes are described by what is known (null in 2020-21, filled in 2026-27). (#2051)
