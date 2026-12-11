- **NFL:** `NFL_SUMMARY_PREDICTION`, Game on Paper's pregame projection fit on the team summaries' `net_adj_epa`
  (2006-2025, a slope per games-played bucket), and `tools/models/nfl_prediction/fit_pregame.py`, which fits it
  and re-derives `NFL_CONSTANTS` from the committed 2023 fixtures (its fitting script had been lost). (#1616)
