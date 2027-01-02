- **NCAA:** the captures `scrape.ncaa.games` and `scrape.ncaa.pages` take `--in-season` for the running season. It is
  stored apart, under `<out>/in_season/<season>`, with games up to 14 days ago; a run on a later day adds the days
  since. `scoreboard_paths()` and `season_contest_ids()` take `through=`, the last day wanted. (#2413)
