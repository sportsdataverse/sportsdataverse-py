- **ESPN:** any ESPN HTTP 400 whose message names a "query param" as not supported raises `ValueError`, like any bad
  request; it was `NoDataError`. `espn_<league>_players_index(active=True)` in the 30 league prefixes that reject
  `active` is one case. (#1526)
