- **National Lacrosse League and amateur golf:** 20 functions. `nll_*` reads the league's own feed (`nll_schedule()`,
  `nll_match_player_stats()`); `wagr_*` reads the World Amateur Golf Ranking, college events included (`wagr_events()`,
  `wagr_event_results()`). Each calls the source when you run it; no key is needed. (#1835)
