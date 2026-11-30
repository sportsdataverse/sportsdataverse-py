- **MBB / WBB:** the stats.ncaa.org pbp (`parse_ncaa_bb_game_pbp`) adds the LiveStats flags `points_in_paint`,
  `from_turnover`, `second_chance`, `fast_break` and `in_penalty` (Int8, the NBA / WNBA CDN names; `in_penalty`
  is always null, as stats.ncaa.org has no such token), null on pre-LiveStats pages. (#1418)
- **MBB / WBB:** the same pbp adds `foul_subtype`, `turnover_subtype` and `free_throws_awarded`, read from the
  vendor tokens in `event_description` (e.g. `personal`, `badpass`, `2freethrow`). (#1418)
