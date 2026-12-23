- **NFL and CFB play-by-play:** a game with an impossible `statYardage` (-100, -999) no longer crashes on
  polars 2.0.0. The repair read a two-chunk struct column, which polars 2.0.0 panics on and 2.2 does not.
  Values do not change. (#1837)
