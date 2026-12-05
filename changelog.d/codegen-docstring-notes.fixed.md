- **Docs:** a deprecated ESPN wrapper's summary line leads with "Deprecated, removed in 0.4.0" (and the
  replacement), as does a deprecated endpoint's docs-index row, so the reference index tables and the docs
  index mark it. An endpoint with no summary reads as its humanized name ("Season QBR week."). (#1503)
- **Docs:** the soccer-only note on `season_type_leaders` (season type 1, not 2) now appears only in
  the soccer leagues' docstrings; it had been in every league's, cricket and the NBA included. (#1503)
