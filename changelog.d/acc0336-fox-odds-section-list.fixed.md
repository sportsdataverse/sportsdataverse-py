- **Fox:** `fox_nba_odds`, `fox_wnba_odds`, `fox_mbb_odds`, `fox_wbb_odds` and `fox_nhl_odds` return the six-pack
  (spread or puck line, to-win, total) again. The parser now reads Fox's `sectionList` `six-pack` module as well as the
  top-level `sixPack` key. (#1676)
- **Fox:** those five, `fox_nfl_odds` and `fox_mlb_odds` return a zero-row frame with the documented columns for a game
  with no line. (#1676)
