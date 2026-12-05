- **ESPN:** the 40 `espn_<league>_player_news` wrappers warn and are removed in 0.4.0: on 2026-12-05 Site v2
  `athletes/{id}/news` answered no articles for every non-soccer athlete tried, and the same 10 for every soccer
  one. (#1520)
- **ESPN:** `espn_<league>_player_overview(..., return_parsed=False)` carried the athlete's news in its `news` list
  where checked (nba, wnba, nfl, mlb, nhl, cfb, mbb, eng.1, usa.1); `espn_fantasy_player_news` has it for the five
  fantasy games. (#1520)
