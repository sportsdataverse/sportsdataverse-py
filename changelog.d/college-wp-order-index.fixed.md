- **MBB / WBB:** the season win-probability compile (`build_mbb_season_wp`, `build_wbb_season_wp`) keeps the
  repaired event order: a game whose rows all carry `order_index` is sorted and scored in that order, so the
  and-one repair is no longer undone. A frame without `order_index` comes out byte-identical. (#1493)
