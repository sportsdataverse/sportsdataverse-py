- **ESPN:** `espn_*_game_propbets` takes a positional `provider_id` before `cid` (the route is now one book's
  `.../odds/{provider_id}/propBets`), so an old `(event_id, cid)` call sends `cid` as the provider id. (#1676)
- **ESPN:** `espn_*_player_bio` reads Web v3 and returns a dict of two frames (`team_history`, `awards`), and
  `espn_*_game_team_record` returns one row per record (overall, home, road, ...) with new columns. (#1676)
- **ESPN:** `season_qbr`, `season_qbr_week`, `player_vs_player` and `game_leaders` return one row per stat (or per
  category and leader) with new columns, in place of the one row per item whose stats sat in a string. (#1676)
