- **NCAA:** `scrape.ncaa.games` and `scrape.ncaa.pages` take `--in-season` for the running season, stored apart under
  `<out>/in_season/<season>/`: games up to 14 days ago, where a later run adds the days since, and team pages once.
  `scoreboard_paths()` and `season_contest_ids()` take `through=`, the last day wanted. (#2413)
