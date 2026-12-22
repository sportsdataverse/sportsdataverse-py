- **stats.ncaa.org scraper:** the parse stage takes `--compress`, which writes each parsed game as
  `{contest_id}.json.gz` (about 3% of the size) and removes the plain file. The parse and ESPN id stages read
  both forms, and a game stored compressed stays compressed when it is updated. Without the flag nothing
  changes. (#1789)
