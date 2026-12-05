- **ESPN:** the 40 `espn_<league>_player_news` wrappers warn and are removed in 0.4.0: on 2026-12-05 Site v2
  `athletes/{id}/news` answered no articles for every non-soccer athlete tried, and the same 10 for every soccer
  one. (#1520)
- **ESPN:** an athlete's news is the `news` list of `espn_<league>_player_overview(..., return_parsed=False)`, and
  `espn_fantasy_player_news` has it for the five fantasy games. (#1520)
