- **Basketball:** `nba_pbp_canonical` writes its nine shared event-detail columns in the v3 descriptors' vocabulary,
  which the NCAA release's sdv-py columns share: `shooting` and `charge` are `foul_class` values, and a replay ruling is
  `overturned`, `stands` or `supported`. A release that carries them keeps its own. (#1576)
- **Basketball:** `add_ncaa_pbp_columns` reads the qualifier columns from the text when parsed rows predate them;
  the NCAA EPV inputs, shot zones and box summary also read `points_in_paint`, `is_assisted` and `from_turnover`.
  (#1576)
