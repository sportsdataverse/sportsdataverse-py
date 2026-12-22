- **stats.ncaa.org scraper:** `--compress` on the parse stage writes each parsed game as `{contest_id}.json.gz`
  (about 3% of the size) and removes the plain file. The parse and ESPN id stages read both forms, and a compressed
  game stays compressed when it is updated. (#1789)
