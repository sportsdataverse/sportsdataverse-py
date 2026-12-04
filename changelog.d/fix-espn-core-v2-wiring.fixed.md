- **ESPN:** `espn_<league>_teams_core` returns one row per team `$ref` (with `count` and
  `page_count`), and `espn_<league>_standings_core` returns the standings `$ref` ESPN answers;
  both were read with Site v2 parsers and returned no rows. (#1484)
