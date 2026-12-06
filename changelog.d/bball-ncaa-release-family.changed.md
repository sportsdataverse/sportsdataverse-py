- **Basketball:** `add_ncaa_pbp_columns` reads the qualifier columns from the text when parsed rows predate them;
  the NCAA EPV inputs, shot zones and box summary also read `points_in_paint`, `is_assisted` and `from_turnover`.
  (#1576)
- **Basketball:** a `Bench` foul on ESPN or stats.nba.com v3 rows reads `foul_class` `technical` (it named no class).
  (#1576)
