- **Hungary:** `hunbasket_player()` and `hunbasket_player_career()` raise `AssetFetchError` for a player page that
  still shows a career, but not in the known tabs. They read it as a player without a career before. (#2157)
- **FEB:** the docs of `feb_standings()` say that finished seasons print league points and no win percentage, so
  `win_pct` is null there. (#2157)
