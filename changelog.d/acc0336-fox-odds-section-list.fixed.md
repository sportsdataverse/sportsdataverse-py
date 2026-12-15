- **Fox:** `fox_nba_odds`, `fox_wnba_odds`, `fox_mbb_odds`, `fox_wbb_odds` and `fox_nhl_odds` return the six-pack
  (spread or puck line, to-win, total) again. Fox sends those sports' odds only as a `sectionList` `six-pack` module,
  not the top-level `sixPack` key football and MLB still carry, so the parser read nothing; it now reads both shapes.
