- **Hungary:** `hunbasket_player_career()` raises `AssetFetchError` for a player page whose career table has another
  form. It used to return no rows, as for a player without a career. (#2145)
- **FEB:** the docs of `feb_standings()` say that finished seasons print league points and no win percentage, so
  `win_pct` is null there. (#2145)
