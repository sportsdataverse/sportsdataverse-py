- **Validation:** a scraping domain validates the raw per-game captures in 7 `*-raw` repos (integrity, completeness
  against the repo's schedule, guarded schema-drift baselines, freshness), wired into the weekly validation cron.
  (#1676)
